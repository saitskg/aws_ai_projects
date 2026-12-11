"""Input selection and publication using Spark's existing filesystem and catalog."""
import json
from datetime import datetime, timedelta, timezone

from spark.jobs.table_specs import GOLD_COLUMNS


def filesystem(spark, uri):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()), path


def write_object(spark, uri, value):
    """Write one JSON object; S3 exposes the replacement when the stream closes."""
    payload = json.dumps(value)
    fs, path = filesystem(spark, uri)
    writer = spark._jvm.java.io.OutputStreamWriter(fs.create(path, True), "UTF-8")
    try:
        writer.write(payload)
    finally:
        writer.close()


def select_inputs(spark, lake_uri, run_id, execution_arn):
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=30)
    tables, file_count, input_bytes = {}, 0, 0
    for name in ("drivers", "passengers", "rides"):
        fs, path = filesystem(spark, f"{lake_uri}/bronze/ride_demo/{name}/")
        if not fs.exists(path):
            raise ValueError(f"No Bronze files for {name}; complete DMS full load first")
        files, paths = fs.listFiles(path, True), []
        while files.hasNext():
            item = files.next()
            uri = item.getPath().toString()
            if uri.endswith(".parquet") and item.getModificationTime() <= cutoff.timestamp() * 1000:
                paths.append(uri)
                file_count += 1
                input_bytes += item.getLen()
                if file_count > 10000 or input_bytes > 2 * 1024**3:
                    raise ValueError("Workshop replay limit exceeded (10,000 files / 2 GiB)")
        if not any(uri.rsplit("/", 1)[-1].startswith("LOAD") for uri in paths):
            raise ValueError(f"No settled full-load files for {name}; wait 30 seconds and retry")
        tables[name] = sorted(paths)
    manifest = {"run_id": run_id, "tables": tables, "file_count": file_count,
                "input_bytes": input_bytes, "landing_cutoff": cutoff.isoformat(),
                "execution_arn": execution_arn}
    write_object(spark, f"{lake_uri}/manifests/{run_id}.json", manifest)
    return manifest


def publish(spark, lake_uri, database, summary, manifest):
    run_id = summary["run_id"]
    if not summary["quality_passed"] or run_id != manifest["run_id"]:
        raise ValueError("Only the validated snapshot from this run can be published")
    for name in GOLD_COLUMNS:
        location = f"{lake_uri}/gold/{name}/snapshot_id={run_id}/"
        fs, marker = filesystem(spark, location + "_SUCCESS")
        if not fs.exists(marker):
            raise ValueError(f"Incomplete output for {name}; refusing to publish")
        # Hive support uses Glue in EMR; no crawler or separate publisher is needed.
        spark.sql(f"ALTER TABLE `{database}`.`{name}` ADD IF NOT EXISTS "
                  f"PARTITION (snapshot_id='{run_id}') LOCATION '{location}'")
    metadata = {**summary, "refreshed_at": datetime.now(timezone.utc).isoformat(),
                "landing_cutoff": manifest["landing_cutoff"], "file_count": manifest["file_count"],
                "currency": "USD", "business_timezone": "UTC", "execution_arn": manifest["execution_arn"]}
    write_object(spark, f"{lake_uri}/metadata/history/{run_id}.json", metadata)
    # Publish last: all six partitions exist before consumers can select this run.
    write_object(spark, f"{lake_uri}/metadata/current/latest.json", metadata)
    return metadata
