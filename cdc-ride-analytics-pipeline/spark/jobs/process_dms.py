"""One EMR job: select DMS files, replay, validate, build, and publish a snapshot."""
from __future__ import annotations

import json
import re
import sys
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from spark.jobs.bronze_to_silver import current_state, enrich_rides
from spark.jobs.data_quality import validate
from spark.jobs.silver_to_gold import build_gold
from spark.jobs.snapshot_io import publish, select_inputs


def write_json(spark, path, value):
    spark.createDataFrame([(json.dumps(value),)], ["value"]).coalesce(1).write.mode("overwrite").text(path)


def run(spark, lake_uri, database, execution_arn):
    # A new ID per job attempt keeps every previously published snapshot immutable.
    run_id = uuid.uuid4().hex[:24]
    manifest = select_inputs(spark, lake_uri, run_id, execution_arn)
    silver = {name: current_state(spark, name, paths).cache() for name, paths in manifest["tables"].items()}
    quality = validate(silver)
    report_base = f"{lake_uri}/quality-reports/{run_id}"
    write_json(spark, f"{report_base}/quality", quality)
    if not quality["passed"]:
        raise ValueError(f"Quality checks failed; see {report_base}/quality")
    silver["rides"] = enrich_rides(silver["rides"])
    source_counts = {name: df.count() for name, df in silver.items()}
    for name, df in silver.items():
        df.write.mode("overwrite").parquet(f"{lake_uri}/silver/{name}/snapshot_id={run_id}")
    gold_counts = {}
    for name, df in build_gold(silver).items():
        gold_counts[name] = df.count()
        df.write.mode("overwrite").parquet(f"{lake_uri}/gold/{name}/snapshot_id={run_id}")
    bounds = silver["rides"].agg(F.min("pickup_date").alias("min_date"), F.max("pickup_date").alias("max_date")).first()
    summary = {"run_id": run_id, "quality_passed": True, "source_counts": source_counts, "gold_counts": gold_counts,
               "min_date": str(bounds.min_date) if bounds.min_date else None,
               "max_date": str(bounds.max_date) if bounds.max_date else None,
               "processing_finished_at": datetime.now(timezone.utc).isoformat()}
    write_json(spark, f"{report_base}/summary", summary)
    metadata = publish(spark, lake_uri, database, summary, manifest)
    print(json.dumps(metadata))
    return metadata


def main():
    if len(sys.argv) != 4:
        raise SystemExit("Usage: process_dms.py <bucket> <glue-database> <execution-arn>")
    bucket, database, execution_arn = sys.argv[1:]
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket) or not re.fullmatch(r"[a-zA-Z0-9_]+", database):
        raise ValueError("Invalid bucket or Glue database name")
    spark = (SparkSession.builder.appName("RideAnalyticsDmsSnapshot")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "true")
             .enableHiveSupport().getOrCreate())
    try:
        run(spark, f"s3://{bucket}", database, execution_arn)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
