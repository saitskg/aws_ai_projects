-- All sample timestamps are UTC; money is USD. Run before starting DMS.
CREATE DATABSE rides;

CREATE SCHEMA IF NOT EXISTS ride_demo;

CREATE TABLE IF NOT EXISTS ride_demo.drivers (
    driver_id varchar(64) PRIMARY KEY,
    name varchar(120) NOT NULL,
    city varchar(80) NOT NULL,
    vehicle_type varchar(20) NOT NULL,
    rating numeric(3,2) NOT NULL CHECK (rating BETWEEN 0 AND 5),
    is_active boolean NOT NULL DEFAULT true,
    registration_date date NOT NULL,
    updated_at timestamp NOT NULL DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
);

CREATE TABLE IF NOT EXISTS ride_demo.passengers (
    passenger_id varchar(64) PRIMARY KEY,
    name varchar(120) NOT NULL,
    city varchar(80) NOT NULL,
    registration_date date NOT NULL,
    updated_at timestamp NOT NULL DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
);

CREATE TABLE IF NOT EXISTS ride_demo.rides (
    ride_id varchar(64) PRIMARY KEY,
    driver_id varchar(64) NOT NULL REFERENCES ride_demo.drivers(driver_id),
    passenger_id varchar(64) NOT NULL REFERENCES ride_demo.passengers(passenger_id),
    pickup_datetime timestamp NOT NULL,
    dropoff_datetime timestamp,
    pickup_latitude double precision NOT NULL,
    pickup_longitude double precision NOT NULL,
    dropoff_latitude double precision,
    dropoff_longitude double precision,
    fare_amount numeric(12,2) NOT NULL CHECK (fare_amount >= 0),
    tip_amount numeric(12,2) NOT NULL DEFAULT 0 CHECK (tip_amount >= 0),
    surge_multiplier numeric(5,2) NOT NULL DEFAULT 1 CHECK (surge_multiplier >= 1),
    ride_status varchar(20) NOT NULL CHECK (ride_status IN ('completed', 'cancelled', 'in_progress')),
    updated_at timestamp NOT NULL DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    CHECK (dropoff_datetime IS NULL OR dropoff_datetime >= pickup_datetime)
);

-- Full row images make update/delete demonstrations easy to inspect in DMS.
ALTER TABLE ride_demo.drivers REPLICA IDENTITY FULL;
ALTER TABLE ride_demo.passengers REPLICA IDENTITY FULL;
ALTER TABLE ride_demo.rides REPLICA IDENTITY FULL;
