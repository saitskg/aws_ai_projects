"""Replay a frozen DMS file manifest into current-state Silver datasets."""
import re

from pyspark.sql import Window, functions as F
from spark.jobs.table_specs import PRIMARY_KEYS, SOURCE_COLUMNS


def current_state(spark, table, paths):
    if not paths:
        raise ValueError(f"No DMS files for {table}; finish the initial full load first")
    expected = SOURCE_COLUMNS[table]
    full_load = [p for p in paths if re.search(r"/LOAD[0-9A-Fa-f]+\.parquet$", p)]
    full_load_set = set(full_load)
    cdc = [p for p in paths if p not in full_load_set]
    frames = []
    for files, is_cdc in ((full_load, False), (cdc, True)):
        if not files:
            continue
        frame = spark.read.option("mergeSchema", "true").parquet(*files)
        frame = frame.toDF(*[name.lower() for name in frame.columns])
        required = set(expected) | {"dms_commit_ts"}
        # Full-load rows form the sequence-zero baseline; their source change
        # sequence is never used. CDC rows must carry a real sequence for replay.
        if is_cdc:
            required.add("dms_change_seq")
        missing = required - set(frame.columns)
        if missing:
            phase = "CDC" if is_cdc else "full-load"
            raise ValueError(
                f"{table}: {phase} files missing DMS columns {sorted(missing)}; "
                f"found columns {frame.columns}; example file: {files[0]}"
            )
        # Parquet full-load files may omit the operation field. Every LOAD row is an insert.
        # CDC must retain its first-column I/U/D value so deletes cannot be silently lost.
        operation_column = frame.columns[0]
        if is_cdc and operation_column in required:
            raise ValueError("CDC operation field is missing; disable insert-only endpoint options")
        frames.append(frame.select(*expected,
            (F.col(operation_column) if is_cdc else F.lit("I")).alias("_op"),
            F.input_file_name().alias("_source_file"), F.lit(is_cdc).alias("_is_cdc"),
            (F.col("dms_change_seq") if is_cdc else F.lit("0" * 35)).alias("_seq")))
    raw = frames[0]
    for frame in frames[1:]:
        raw = raw.unionByName(frame)
    pk = PRIMARY_KEYS[table]
    invalid = (F.col(pk).isNull() | (F.trim(F.col(pk)) == "") | F.col("_op").isNull()
               | ~F.col("_op").isin("I", "U", "D")
               | (F.col("_is_cdc") & (F.col("_seq").isNull() | ~F.col("_seq").rlike(r"^[0-9]{35}$"))))
    if raw.filter(invalid).limit(1).count():
        raise ValueError(f"{table}: invalid operation, primary key, or CDC sequence; refusing to guess ordering")
    # A repeated identical event is safe; conflicting events at one sequence are not.
    payload = F.sha2(F.to_json(F.struct(*[F.col(c) for c in expected], F.col("_op"))), 256)
    conflicts = raw.withColumn("_payload", payload).groupBy(pk, "_seq").agg(F.countDistinct("_payload").alias("n"))
    if conflicts.filter("n > 1").limit(1).count():
        raise ValueError(f"{table}: conflicting rows at the same sequence; do not reload DMS into an existing landing prefix")
    ordering = Window.partitionBy(pk).orderBy(F.col("_seq").desc(), F.col("_source_file").desc())
    latest = raw.withColumn("_rank", F.row_number().over(ordering)).filter("_rank = 1 AND _op <> 'D'")
    typed = latest.select(*[F.col(c).cast(dtype).alias(c) for c, dtype in expected.items()],
                          F.col("_seq").alias("_source_change_seq"), F.col("_source_file"))
    return typed


def enrich_rides(rides):
    # Great-circle distance, not a road routing distance. Spark expressions avoid Python UDFs.
    lat1, lat2 = F.radians("pickup_latitude"), F.radians("dropoff_latitude")
    dlat = lat2 - lat1
    dlon = F.radians(F.col("dropoff_longitude") - F.col("pickup_longitude"))
    a = F.pow(F.sin(dlat / 2), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlon / 2), 2)
    distance = 6371 * 2 * F.asin(F.sqrt(F.least(F.lit(1.0), F.greatest(F.lit(0.0), a))))
    return (rides.withColumn("pickup_date", F.to_date("pickup_datetime"))
            .withColumn("pickup_hour", F.hour("pickup_datetime"))
            .withColumn("ride_duration_minutes", F.round((F.col("dropoff_datetime").cast("long") - F.col("pickup_datetime").cast("long")) / 60, 2))
            .withColumn("ride_distance_km", F.when(F.col("dropoff_latitude").isNotNull() & F.col("dropoff_longitude").isNotNull(), F.round(distance, 2)))
            .withColumn("total_fare", (F.col("fare_amount") + F.col("tip_amount")).cast("decimal(18,2)")))
