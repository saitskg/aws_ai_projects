"""Spark validation, transaction updates, and daily aggregation for the managed Glue job."""

from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

RAW_COLUMNS = [
    "record_id",
    "source_row",
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "invoice_timestamp",
    "unit_price",
    "customer_id",
    "country",
    "record_version",
]
FACT_COLUMNS = [
    "record_id",
    "source_row",
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "invoice_timestamp",
    "unit_price",
    "customer_id",
    "country",
    "record_version",
    "business_date",
    "line_amount",
    "payload_hash",
]


def normalize(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Parse source fields and separate unusable records with an explicit rejection reason."""
    typed = raw.select(
        F.trim("record_id").alias("record_id"),
        F.col("source_row").cast("long").alias("source_row"),
        F.upper(F.trim("invoice_no")).alias("invoice_no"),
        F.trim("stock_code").alias("stock_code"),
        F.trim("description").alias("description"),
        F.col("quantity").cast("long").alias("quantity"),
        F.to_timestamp("invoice_timestamp", "yyyy-MM-dd'T'HH:mm:ss").alias("invoice_timestamp"),
        F.col("unit_price").cast("decimal(18,4)").alias("unit_price"),
        F.when(F.length(F.trim("customer_id")) > 0, F.trim("customer_id")).alias("customer_id"),
        F.trim("country").alias("country"),
        F.col("record_version").cast("long").alias("record_version"),
    )
    # Unknown customer IDs are valid; inventing an identity would misrepresent the source.
    reason = (
        F.when(F.col("record_id").isNull() | (F.length("record_id") == 0), "missing_record_id")
        .when(F.col("source_row").isNull(), "invalid_source_row")
        .when(
            F.col("invoice_no").isNull() | ~F.col("invoice_no").rlike("^C?[0-9]{6}$"),
            "invalid_invoice",
        )
        .when(F.col("stock_code").isNull() | (F.length("stock_code") == 0), "missing_product")
        .when(F.col("description").isNull() | (F.length("description") == 0), "missing_description")
        .when(F.col("invoice_timestamp").isNull(), "invalid_timestamp")
        .when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "non_positive_price")
        .when(F.col("quantity").isNull() | (F.col("quantity") == 0), "invalid_quantity")
        .when(F.col("country").isNull() | (F.length("country") == 0), "missing_country")
        .when(F.col("record_version").isNull() | (F.col("record_version") < 1), "invalid_version")
        .when(
            F.col("invoice_no").startswith("C") != (F.col("quantity") < 0),
            "inconsistent_cancellation",
        )
    )
    checked = typed.withColumn("rejection_reason", reason)
    rejected = checked.filter(F.col("rejection_reason").isNotNull())
    valid = checked.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")

    # Hash the business payload, excluding its revision number. Equal revisions must be identical.
    payload = F.to_json(F.struct(*[F.col(c) for c in RAW_COLUMNS if c != "record_version"]))
    valid = (
        valid.withColumn("business_date", F.to_date("invoice_timestamp"))
        .withColumn(
            "line_amount", F.round(F.col("quantity") * F.col("unit_price"), 2).cast("decimal(20,2)")
        )
        .withColumn("payload_hash", F.sha2(payload, 256))
    )
    conflicts = (
        valid.groupBy("record_id", "record_version")
        .agg(F.countDistinct("payload_hash").alias("payloads"))
        .filter("payloads > 1")
    )
    if conflicts.limit(1).count():
        raise ValueError("One record/version has conflicting payloads; publish a higher revision")

    # Repeated deliveries collapse to one row; a higher revision wins within the same batch.
    ranking = Window.partitionBy("record_id").orderBy(F.desc("record_version"))
    valid = valid.withColumn("rank", F.row_number().over(ranking)).filter("rank = 1").drop("rank")
    return valid.select(*FACT_COLUMNS), rejected


def aggregate_daily(facts: DataFrame) -> DataFrame:
    """Aggregate date/country; keep invoice counts additive by excluding product dimensions."""
    sale, credit = F.col("quantity") > 0, F.col("quantity") < 0
    daily = facts.groupBy("business_date", "country").agg(
        F.sum(F.when(sale, F.col("line_amount")).otherwise(0))
        .cast("decimal(20,2)")
        .alias("gross_sales"),
        F.sum(F.when(credit, -F.col("line_amount")).otherwise(0))
        .cast("decimal(20,2)")
        .alias("credit_value"),
        F.countDistinct(F.when(sale, F.col("invoice_no"))).alias("orders"),
        F.countDistinct(F.when(credit, F.col("invoice_no"))).alias("credit_notes"),
        F.sum(F.when(sale, F.col("quantity")).otherwise(0)).alias("units_sold"),
        F.sum(F.when(credit, -F.col("quantity")).otherwise(0)).alias("units_cancelled"),
        F.count("record_id").alias("line_count"),
    )
    # Cancellation value belongs to its own invoice date: the source has no original-order link.
    return daily.withColumn(
        "net_sales", (F.col("gross_sales") - F.col("credit_value")).cast("decimal(20,2)")
    )


def changed_records(existing: DataFrame, incoming: DataFrame) -> DataFrame:
    """Select new/higher revisions and preserve the invoice-count grain contract."""
    matched = incoming.alias("new").join(existing.alias("old"), "record_id")
    conflicts = matched.filter(
        (F.col("new.record_version") == F.col("old.record_version"))
        & (F.col("new.payload_hash") != F.col("old.payload_hash"))
    )
    if conflicts.limit(1).count():
        raise ValueError("Changed payload reused an existing revision; increment record_version")
    versions = existing.select("record_id", F.col("record_version").alias("stored_version"))
    changes = (
        incoming.join(versions, "record_id", "left")
        .filter(
            F.col("stored_version").isNull() | (F.col("record_version") > F.col("stored_version"))
        )
        .drop("stored_version")
    )

    # Check only invoices touched by changes. Moving only part of a multi-line invoice would
    # make summed daily invoice counts incorrect, so reject it before any fact commit.
    old_invoices = existing.join(changes.select("record_id"), "record_id").select("invoice_no")
    invoices = old_invoices.union(changes.select("invoice_no")).distinct()
    remaining = existing.join(invoices, "invoice_no").join(
        changes.select("record_id"), "record_id", "left_anti"
    )
    grain = ["invoice_no", "business_date", "country"]
    prospective = remaining.select(*grain).union(changes.select(*grain))
    violations = (
        prospective.groupBy("invoice_no")
        .agg(F.countDistinct(F.struct("business_date", "country")).alias("groups"))
        .filter("groups > 1")
    )
    if violations.limit(1).count():
        raise ValueError("An invoice must belong to one date/country; correct its lines together")
    return changes.select(*FACT_COLUMNS)


def merge_facts(spark, fact_table: str, incoming: DataFrame):
    """Idempotent Iceberg upsert; an older or identical version cannot overwrite a newer one."""
    incoming.createOrReplaceTempView("incoming_transactions")
    spark.sql(f"""
        MERGE INTO {fact_table} target
        USING incoming_transactions source ON target.record_id = source.record_id
        WHEN MATCHED AND source.record_version > target.record_version THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def replace_affected_dates(spark, fact_table: str, gold_table: str, dates: list[str]):
    """One atomic gold commit replaces entire affected date partitions, including removed groups."""
    if not dates:
        return 0
    # Typed date literals avoid casting the partition column to string. Iceberg can translate
    # a date predicate into a partition overwrite, whereas a casted expression is unsupported.
    predicate = F.col("business_date").isin([date.fromisoformat(value) for value in dates])
    refreshed = aggregate_daily(spark.table(fact_table).filter(predicate)).cache()
    try:
        # Materialize and validate before changing the published aggregate snapshot.
        row_count = refreshed.count()
        if refreshed.filter("gross_sales < 0 OR credit_value < 0 OR orders < 0").limit(1).count():
            raise ValueError("Aggregate validation failed")
        refreshed.writeTo(gold_table).overwrite(predicate)
        return row_count
    finally:
        refreshed.unpersist()
