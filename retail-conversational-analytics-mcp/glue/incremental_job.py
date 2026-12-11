"""AWS Glue entry point: discover immutable arrivals, upsert facts, publish affected dates."""

import hashlib
import json
import logging
import re
import sys
import uuid
from datetime import UTC, datetime

import boto3
from botocore.exceptions import ClientError
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

# Glue downloads this companion file through --extra-py-files; local imports use the package.
try:
    from transforms import (
        RAW_COLUMNS,
        changed_records,
        merge_facts,
        normalize,
        replace_affected_dates,
    )
except ImportError:
    from glue.transforms import (
        RAW_COLUMNS,
        changed_records,
        merge_facts,
        normalize,
        replace_affected_dates,
    )

LOG = logging.getLogger(__name__)


def read_json(s3, bucket, key):
    try:
        return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    except ClientError as error:
        if error.response["Error"]["Code"] in {"NoSuchKey", "404"}:
            return None
        raise


def write_json(s3, bucket, key, value):
    s3.put_object(
        Bucket=bucket, Key=key, Body=json.dumps(value).encode(), ContentType="application/json"
    )


def create_tables(spark, database, bucket):
    """Create the two Iceberg tables once; the Glue database itself is provisioned manually."""
    facts, gold = f"glue_catalog.{database}.transactions", f"glue_catalog.{database}.sales_daily"
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {facts} (
          record_id STRING, source_row BIGINT, invoice_no STRING, stock_code STRING,
          description STRING, quantity BIGINT, invoice_timestamp TIMESTAMP,
          unit_price DECIMAL(18,4), customer_id STRING, country STRING, record_version BIGINT,
          business_date DATE, line_amount DECIMAL(20,2), payload_hash STRING
        ) USING iceberg PARTITIONED BY (business_date)
        LOCATION 's3://{bucket}/warehouse/transactions'
        TBLPROPERTIES (
          'format-version'='2', 'write.format.default'='parquet',
          'write.spark.fanout.enabled'='false', 'write.distribution-mode'='hash'
        )
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {gold} (
          business_date DATE, country STRING, gross_sales DECIMAL(20,2),
          credit_value DECIMAL(20,2), orders BIGINT, credit_notes BIGINT,
          units_sold BIGINT, units_cancelled BIGINT, line_count BIGINT, net_sales DECIMAL(20,2)
        ) USING iceberg PARTITIONED BY (business_date)
        LOCATION 's3://{bucket}/warehouse/sales_daily'
        TBLPROPERTIES (
          'format-version'='2', 'write.format.default'='parquet',
          'write.spark.fanout.enabled'='false', 'write.distribution-mode'='hash'
        )
    """)
    return facts, gold


def process_batch(spark, s3, bucket, facts, gold, manifest):
    batch = manifest["batch_id"]
    fingerprint = hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
    receipt_key = f"state/commits/{batch}.json"
    receipt = read_json(s3, bucket, receipt_key)
    if receipt:
        if receipt["manifest_hash"] != fingerprint:
            raise ValueError(f"Committed batch {batch} was changed; use a new batch ID")
        LOG.info("Already committed: batch=%s", batch)
        return
    previous = manifest.get("previous_batch")
    if previous and not read_json(s3, bucket, f"state/commits/{previous}.json"):
        raise ValueError(f"Batch {batch} requires committed predecessor {previous}")

    # A manifest is uploaded last. Verify its data before Spark is allowed to update any table.
    data_key = manifest["data_key"]
    if data_key != f"raw/{batch}/transactions.csv":
        raise ValueError("Manifest data_key must refer to its own batch folder")
    checksum = hashlib.sha256()
    body = s3.get_object(Bucket=bucket, Key=data_key)["Body"]
    for block in body.iter_chunks(chunk_size=1024 * 1024):
        checksum.update(block)
    body.close()
    if checksum.hexdigest() != manifest["sha256"]:
        raise ValueError(f"Checksum mismatch for {batch}; upload the complete immutable CSV")

    schema = StructType([StructField(name, StringType()) for name in RAW_COLUMNS])
    raw = (
        spark.read.schema(schema)
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .option("multiLine", True)
        .option("escape", '"')
        .csv(f"s3://{bucket}/{data_key}")
        .cache()
    )
    try:
        raw_count = raw.count()
        if raw_count != manifest["row_count"]:
            raise ValueError(f"Batch {batch}: manifest row count does not match CSV")
        incoming, rejected = normalize(raw)
        incoming = incoming.cache()
        valid_count, rejected_count = incoming.count(), rejected.count()
        LOG.info(
            "batch=%s delivered=%s unique_valid=%s rejected=%s",
            batch,
            raw_count,
            valid_count,
            rejected_count,
        )
        if rejected_count:
            rejected.write.mode("overwrite").parquet(f"s3://{bucket}/quarantine/{batch}")
        if not valid_count:
            raise ValueError("No valid transactions; nothing will be published")

        existing = spark.table(facts)
        # Silently retaining an old value after an invalid correction would conceal a failure.
        if (
            rejected.select("record_id")
            .join(existing.select("record_id"), "record_id")
            .limit(1)
            .count()
        ):
            raise ValueError(
                "An invalid record targets an existing transaction; repair the arrival"
            )
        changes = changed_records(existing, incoming).cache()
        LOG.info("batch=%s changed_records=%s", batch, changes.count())

        plan_key = f"state/plans/{batch}.json"
        plan = read_json(s3, bucket, plan_key)
        if plan and plan["manifest_hash"] != fingerprint:
            raise ValueError("An in-progress batch is immutable; restore its original contents")
        if not plan:
            # Save BOTH old and new dates before merging. If a correction moves a line to another
            # date, a retry after the fact commit must still remove it from its old aggregate.
            old_dates = existing.join(changes.select("record_id"), "record_id").select(
                "business_date"
            )
            affected = old_dates.union(changes.select("business_date")).distinct()
            plan = {
                "manifest_hash": fingerprint,
                "affected_dates": sorted(
                    row.business_date.isoformat() for row in affected.collect()
                ),
            }
            write_json(s3, bucket, plan_key, plan)

        # The MCP service checks this marker before and after queries. Iceberg commits are atomic
        # per table, but not across both tables and S3 state, so queries pause during publication.
        write_json(
            s3,
            bucket,
            "state/publication.json",
            {
                "status": "updating",
                "batch_id": batch,
                "started_at": datetime.now(UTC).isoformat(),
            },
        )
        merge_facts(spark, facts, changes)
        output_count = replace_affected_dates(spark, facts, gold, plan["affected_dates"])
        state = {
            "status": "ready",
            "batch_id": batch,
            "publication_id": str(uuid.uuid4()),
            "source_through": manifest["source_through"],
            "published_at": datetime.now(UTC).isoformat(),
            "affected_dates": plan["affected_dates"],
            "aggregate_rows_replaced": output_count,
            "delivered_rows": raw_count,
            "valid_unique_rows": valid_count,
            "rejected_rows": rejected_count,
        }
        write_json(s3, bucket, "state/publication.json", state)
        # Receipt is last: failure before this point causes an idempotent replay on the next run.
        write_json(s3, bucket, receipt_key, {**state, "manifest_hash": fingerprint})
        LOG.info(
            "Committed batch=%s affected_dates=%s gold_rows=%s",
            batch,
            len(plan["affected_dates"]),
            output_count,
        )
    finally:
        raw.unpersist()
        if "incoming" in locals():
            incoming.unpersist()
        if "changes" in locals():
            changes.unpersist()


def main():
    from awsglue.utils import getResolvedOptions

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "DATABASE"])
    bucket, database = args["BUCKET"], args["DATABASE"]
    if not re.fullmatch(r"[a-z][a-z0-9_]*", database) or not re.fullmatch(r"[a-z0-9.-]+", bucket):
        raise ValueError("Invalid database or bucket identifier")
    # --conf supplies the Iceberg extension before Spark starts; set the catalog here for clarity.
    spark = (
        SparkSession.builder.config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        # Iceberg 1.7.1 vectorized reads can corrupt results/crash on large partitions.
        # Use the row reader consistently; see apache/iceberg issue #12178.
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue_catalog.warehouse", f"s3://{bucket}/warehouse/")
        .config(
            "spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog"
        )
        .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    s3 = boto3.client("s3")
    facts, gold = create_tables(spark, database, bucket)
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="raw/"):
        keys.extend(
            item["Key"]
            for item in page.get("Contents", [])
            if item["Key"].endswith("/manifest.json")
        )
    for key in sorted(keys):
        manifest = read_json(s3, bucket, key)
        batch = manifest["batch_id"]
        datetime.strptime(batch, "%Y-%m-%d")
        if key != f"raw/{batch}/manifest.json":
            raise ValueError("Manifest path does not match its batch_id")
        process_batch(spark, s3, bucket, facts, gold, manifest)
    LOG.info("All %s discovered arrivals have been checked", len(keys))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
