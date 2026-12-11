"""Generate historical rides or live source changes for the DMS demonstration.

Connection: PGHOST, PGUSER, PGDATABASE (default rides), PGPORT (default 5432),
PGSSLMODE (default require), optional PGSSLROOTCERT. The password is prompted
unless PGPASSWORD is set. This program writes PostgreSQL only; DMS handles S3.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import getpass
import json
import os
import time
import uuid

import psycopg

DRIVERS = [
    ("DRV000001", "Driver One", "Oakland", "Sedan", Decimal("4.70")),
    ("DRV000002", "Driver Two", "San Francisco", "SUV", Decimal("4.60")),
    ("DRV000003", "Driver Three", "San Jose", "Sedan", Decimal("4.80")),
    ("DRV000004", "Driver Four", "Oakland", "SUV", Decimal("4.50")),
]
RIDE_INSERT = """
INSERT INTO ride_demo.rides
(ride_id, driver_id, passenger_id, pickup_datetime, dropoff_datetime,
 pickup_latitude, pickup_longitude, dropoff_latitude, dropoff_longitude,
 fare_amount, tip_amount, surge_multiplier, ride_status, updated_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def emit(value):
    print(json.dumps(value, default=str), flush=True)


def connect():
    if not os.environ.get("PGHOST") or not os.environ.get("PGUSER"):
        raise SystemExit("Set PGHOST and PGUSER first; see execution guide section 3.2.")
    return psycopg.connect(
        host=os.environ["PGHOST"], user=os.environ["PGUSER"],
        dbname=os.getenv("PGDATABASE", "rides"), port=os.getenv("PGPORT", "5432"),
        sslmode=os.getenv("PGSSLMODE", "require"), connect_timeout=10,
        password=os.environ.get("PGPASSWORD") or getpass.getpass("PostgreSQL password: "),
        application_name="ride-demo-generator", autocommit=True,
    )


def ride_values(ride_id, driver, passenger, pickup, fare, cancelled=False, updated=None):
    return (
        ride_id, driver, passenger, pickup,
        None if cancelled else pickup + timedelta(minutes=30),
        37.77, -122.41, None if cancelled else 37.80, None if cancelled else -122.27,
        Decimal(0) if cancelled else fare, Decimal(0) if cancelled else Decimal(2),
        Decimal(1), "cancelled" if cancelled else "completed",
        updated or pickup + timedelta(minutes=35),
    )


def historical(conn, args):
    """One atomic initial load. Refuse to replace or duplicate existing source data."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("""SELECT EXISTS (SELECT 1 FROM ride_demo.rides)
                         OR EXISTS (SELECT 1 FROM ride_demo.drivers)
                         OR EXISTS (SELECT 1 FROM ride_demo.passengers)""")
        if cur.fetchone()[0]:
            raise SystemExit("Historical data is already present. Use live mode; use an empty lab database for a new historical load.")
        registration = min(date(2025, 1, 1), args.start_date)
        cur.executemany("""INSERT INTO ride_demo.drivers
            (driver_id, name, city, vehicle_type, rating, registration_date)
            VALUES (%s, %s, %s, %s, %s, %s)""", [(*row, registration) for row in DRIVERS])
        cur.executemany("""INSERT INTO ride_demo.passengers
            (passenger_id, name, city, registration_date) VALUES (%s, %s, %s, %s)""",
            [(f"PAS{i:06d}", f"Passenger {i}", "Oakland", registration) for i in range(1, 7)])
        # Build a day at a time so larger historical loads do not require one giant list.
        for day in range(args.days):
            midnight = datetime.combine(args.start_date + timedelta(days=day), datetime.min.time())
            rows = []
            for index in range(args.rides_per_day):
                number = day * args.rides_per_day + index + 1
                pickup = midnight + timedelta(hours=8 + index % 10)
                rows.append(ride_values(
                    f"HIST{number:06d}", f"DRV{(number - 1) % 3 + 1:06d}",
                    f"PAS{(number - 1) % 6 + 1:06d}", pickup,
                    Decimal(10 + number % 5 * 5), cancelled=number % 5 == 0,
                ))
            cur.executemany(RIDE_INSERT, rows)
    emit({"mode": "historical", "committed": True, "drivers": 4, "passengers": 6,
          "rides": args.days * args.rides_per_day, "start_date": args.start_date,
          "end_date": args.start_date + timedelta(days=args.days - 1)})


def live_batch(conn, batch, count, drivers, passengers):
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    inserted = []
    with conn.transaction(), conn.cursor() as cur:
        for index in range(count):
            offset = (batch - 1) * count + index
            ride_id = "LIVE" + uuid.uuid4().hex
            fare = Decimal(50 + index % 5 * 5)
            pickup = now - timedelta(minutes=30)
            cur.execute(RIDE_INSERT, ride_values(
                ride_id, drivers[offset % len(drivers)], passengers[offset % len(passengers)],
                pickup, fare, updated=now))
            inserted.append({"ride_id": ride_id, "date": pickup.date(), "fare_usd": fare})
        # Correct the oldest historical completed ride. Never modify the primary key.
        cur.execute("""UPDATE ride_demo.rides SET fare_amount = fare_amount + 5, updated_at = %s
            WHERE ride_id = (SELECT ride_id FROM ride_demo.rides
                WHERE ride_status = 'completed' AND ride_id LIKE %s
                ORDER BY updated_at, ride_id LIMIT 1 FOR UPDATE)
            RETURNING ride_id, pickup_datetime::date, fare_amount""", (now, "HIST%"))
        updated = cur.fetchone()
        cur.execute("""DELETE FROM ride_demo.rides
            WHERE ride_id = (SELECT ride_id FROM ride_demo.rides WHERE ride_status = 'cancelled'
                ORDER BY ride_id LIMIT 1 FOR UPDATE)
            RETURNING ride_id, pickup_datetime::date""")
        deleted = cur.fetchone()
        cur.execute("""UPDATE ride_demo.drivers SET is_active = NOT is_active, updated_at = %s
            WHERE driver_id = %s RETURNING driver_id, is_active""", (now, drivers[(batch - 1) % len(drivers)]))
        driver = cur.fetchone()
    # Only report committed events. A failed/interrupted batch rolls back as a whole.
    emit({"mode": "live", "batch": batch, "committed": True, "timezone": "UTC",
          "inserted": inserted,
          "updated_ride": {"ride_id": updated[0], "date": updated[1], "fare_usd": updated[2]} if updated else None,
          "deleted_ride": {"ride_id": deleted[0], "date": deleted[1]} if deleted else None,
          "driver": {"driver_id": driver[0], "is_active": driver[1]},
          "revenue_increase_usd": sum(x["fare_usd"] for x in inserted) + (5 if updated else 0)})


def live(conn, args):
    with conn.cursor() as cur:
        cur.execute("SELECT driver_id FROM ride_demo.drivers ORDER BY driver_id LIMIT 3")
        drivers = [row[0] for row in cur.fetchall()]
        cur.execute("SELECT passenger_id FROM ride_demo.passengers ORDER BY passenger_id LIMIT 1000")
        passengers = [row[0] for row in cur.fetchall()]
    if not drivers or not passengers:
        raise SystemExit("Run historical mode first so rides have valid drivers and passengers.")
    batch = 0
    while args.batches == 0 or batch < args.batches:
        batch += 1
        live_batch(conn, batch, args.rides_per_batch, drivers, passengers)
        if args.batches == 0 or batch < args.batches:
            time.sleep(args.interval_seconds)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    seed = modes.add_parser("historical", help="Load an empty source before starting DMS")
    seed.add_argument("--start-date", type=date.fromisoformat, default=date(2026, 10, 1))
    seed.add_argument("--days", type=int, default=14)
    seed.add_argument("--rides-per-day", type=int, default=10)
    stream = modes.add_parser("live", help="Commit source changes while DMS is running; Ctrl-C stops")
    stream.add_argument("--batches", type=int, default=0, help="0 runs continuously; positive values stop after that many batches")
    stream.add_argument("--interval-seconds", type=float, default=10)
    stream.add_argument("--rides-per-batch", type=int, default=3)
    args = parser.parse_args()
    if args.mode == "historical":
        if not 1 <= args.days <= 366 or not 1 <= args.rides_per_day <= 10000:
            parser.error("Use 1–366 days and 1–10,000 rides per day")
        if args.start_date + timedelta(days=args.days - 1) >= datetime.now(timezone.utc).date():
            parser.error("Historical dates must finish before today (UTC)")
    elif args.batches < 0 or not 1 <= args.rides_per_batch <= 1000 or not 0 < args.interval_seconds <= 86400:
        parser.error("Use batches >= 0, 1–1,000 rides per batch, and an interval > 0 and <= 86400 seconds")
    try:
        with connect() as conn:
            conn.execute("SET TIME ZONE 'UTC'")
            if args.mode == "historical":
                historical(conn, args)
            else:
                live(conn, args)
    except KeyboardInterrupt:
        print("Stopped. Completed batches remain committed; any unfinished batch was rolled back.", flush=True)
    except psycopg.errors.UndefinedTable:
        raise SystemExit("Create the source tables with source_db/schema.sql first.")
    except psycopg.Error as exc:
        raise SystemExit(f"PostgreSQL error ({exc.sqlstate or type(exc).__name__}). Check connection settings, permissions, and source schema. Earlier committed batches remain.") from None


if __name__ == "__main__":
    main()
