"""Read-only Lambda Function URL API. Standard library + AWS-provided boto3."""
from __future__ import annotations

import hmac
import json
import logging
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

athena, s3, secrets = boto3.client("athena"), boto3.client("s3"), boto3.client("secretsmanager")
DATABASE = os.environ.get("ATHENA_DATABASE", "ride_analytics_dev")
WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "primary")
BUCKET = os.environ.get("DATA_BUCKET", "")
KEY_SECRET = os.environ.get("API_KEY_SECRET_ARN", "")
KEY_CACHE = {"value": "", "expires": 0}
LOGGER = logging.getLogger(__name__)


class ApiError(Exception):
    def __init__(self, status, message):
        self.status, self.message = status, message


def api_key():
    if time.monotonic() >= KEY_CACHE["expires"]:
        KEY_CACHE["value"] = json.loads(secrets.get_secret_value(SecretId=KEY_SECRET)["SecretString"])["api_key"]
        KEY_CACHE["expires"] = time.monotonic() + 300
    return KEY_CACHE["value"]


def latest():
    try:
        value = json.loads(s3.get_object(Bucket=BUCKET, Key="metadata/current/latest.json")["Body"].read())
    except ClientError as exc:
        if exc.response["Error"]["Code"] in {"NoSuchKey", "404"}:
            raise ApiError(503, "No published snapshot yet. Complete DMS full load and run the analytics pipeline.") from exc
        raise
    if not re.fullmatch(r"[a-f0-9]{24}", value["run_id"]):
        raise ApiError(503, "Invalid snapshot metadata")
    return value


def parse_date(value, name):
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        raise ApiError(400, f"{name} must use YYYY-MM-DD")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ApiError(400, f"Invalid {name}") from exc


def coerce(value, datatype):
    if value is None:
        return None
    if datatype in {"tinyint", "smallint", "integer", "int", "bigint"}:
        return int(value)
    if datatype in {"float", "real", "double"} or datatype.startswith("decimal"):
        return float(value)
    if datatype == "boolean":
        return value.lower() == "true"
    return value


def query(sql):
    execution_id = athena.start_query_execution(QueryString=sql, QueryExecutionContext={"Database": DATABASE}, WorkGroup=WORKGROUP)["QueryExecutionId"]
    deadline = time.monotonic() + 35
    while True:
        state = athena.get_query_execution(QueryExecutionId=execution_id)["QueryExecution"]["Status"]["State"]
        if state == "SUCCEEDED":
            break
        if state in {"FAILED", "CANCELLED"}:
            LOGGER.error("Athena query %s ended in %s", execution_id, state)
            raise ApiError(502, "Analytics query failed. Check the Athena workgroup query history.")
        if time.monotonic() > deadline:
            athena.stop_query_execution(QueryExecutionId=execution_id)
            raise ApiError(504, "Analytics query timed out. Please try again.")
        time.sleep(0.5)
    records, first = [], True
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=execution_id):
        columns = page["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]
        for row in page["ResultSet"]["Rows"]:
            if first:
                first = False
                continue
            records.append({column["Name"]: coerce(cell.get("VarCharValue"), column["Type"])
                            for column, cell in zip(columns, row["Data"])})
    return records


def metadata(value):
    return {k: value.get(k) for k in ["run_id", "refreshed_at", "landing_cutoff", "min_date", "max_date", "currency", "business_timezone"]}


def dispatch(path, params):
    if path in {"/", "/api/health"}:
        return {"status": "ok", "service": "Ride Analytics"}
    if path not in {"/api/rides/daily", "/api/revenue/summary"} and not path.startswith("/api/drivers/"):
        raise ApiError(404, "Unknown endpoint")
    current = latest()
    info = metadata(current)
    snapshot = current["run_id"]
    if path == "/api/rides/daily":
        day = parse_date(params.get("date"), "date")
        rows = query(f"SELECT * FROM agg_daily_rides WHERE snapshot_id = '{snapshot}' AND pickup_date = DATE '{day}' LIMIT 1")
        return {"date": str(day), "data": rows[0] if rows else None, "metadata": info}
    if path.startswith("/api/drivers/"):
        driver = path.rsplit("/", 1)[-1]
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", driver):
            raise ApiError(400, "Invalid driver_id")
        rows = query(f"SELECT * FROM agg_driver_performance WHERE snapshot_id = '{snapshot}' AND driver_id = '{driver}' LIMIT 1")
        if not rows:
            raise ApiError(404, "Driver not found in the published snapshot")
        row = rows[0]
        return {"driver_id": driver, "driver_info": {k: row[k] for k in ["name", "city", "vehicle_type", "rating", "is_active"]},
                "performance": {k: v for k, v in row.items() if k not in {"driver_id", "name", "city", "vehicle_type", "rating", "is_active", "snapshot_id"}}, "metadata": info}
    if path == "/api/revenue/summary":
        start, end = parse_date(params.get("start_date"), "start_date"), parse_date(params.get("end_date"), "end_date")
        if end < start or (end - start).days > 365:
            raise ApiError(400, "Use an ordered date range of at most 366 days")
        rows = query(f"SELECT pickup_date AS date, total_rides, completed_rides, cancelled_rides, total_revenue, total_tips, total_fare_with_tips FROM agg_daily_rides WHERE snapshot_id = '{snapshot}' AND pickup_date BETWEEN DATE '{start}' AND DATE '{end}' ORDER BY pickup_date")
        summary = {k: sum(row[k] for row in rows) for k in ["total_rides", "completed_rides", "cancelled_rides"]}
        for key in ["total_revenue", "total_tips", "total_fare_with_tips"]:
            summary[key] = float(sum((Decimal(str(row[key])) for row in rows), Decimal(0)))
        summary["avg_fare"] = round(summary["total_revenue"] / summary["completed_rides"], 2) if summary["completed_rides"] else None
        return {"start_date": str(start), "end_date": str(end), "summary": summary, "daily_breakdown": rows,
                "has_data": bool(rows), "metadata": info}
    raise ApiError(404, "Unknown endpoint")


def handler(event, context):
    status = 200
    try:
        method = event.get("requestContext", {}).get("http", {}).get("method", "GET")
        path = event.get("rawPath", "/").rstrip("/") or "/"
        if method != "GET":
            raise ApiError(405, "Only GET is supported")
        if path not in {"/", "/api/health"}:
            headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
            provided = headers.get("x-api-key", "")
            if not provided or not hmac.compare_digest(provided, api_key()):
                raise ApiError(401, "Missing or invalid X-API-Key")
        body = dispatch(path, event.get("queryStringParameters") or {})
    except ApiError as exc:
        status, body = exc.status, {"error": exc.message}
    except Exception:
        LOGGER.exception("Analytics request failed")
        status, body = 500, {"error": "Analytics service error. See Lambda logs."}
    return {"statusCode": status, "headers": {"content-type": "application/json", "cache-control": "no-store"},
            "body": json.dumps(body, allow_nan=False)}
