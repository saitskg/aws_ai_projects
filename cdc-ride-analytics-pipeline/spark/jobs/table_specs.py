"""Source and Gold schema contracts used by Spark processing and publication."""
SOURCE_COLUMNS = {
    "drivers": {"driver_id": "string", "name": "string", "city": "string", "vehicle_type": "string", "rating": "double", "is_active": "boolean", "registration_date": "date", "updated_at": "timestamp"},
    "passengers": {"passenger_id": "string", "name": "string", "city": "string", "registration_date": "date", "updated_at": "timestamp"},
    "rides": {"ride_id": "string", "driver_id": "string", "passenger_id": "string", "pickup_datetime": "timestamp", "dropoff_datetime": "timestamp", "pickup_latitude": "double", "pickup_longitude": "double", "dropoff_latitude": "double", "dropoff_longitude": "double", "fare_amount": "decimal(18,2)", "tip_amount": "decimal(18,2)", "surge_multiplier": "double", "ride_status": "string", "updated_at": "timestamp"},
}
PRIMARY_KEYS = {"drivers": "driver_id", "passengers": "passenger_id", "rides": "ride_id"}
GOLD_COLUMNS = {
    "fact_rides": {**SOURCE_COLUMNS["rides"], "pickup_date": "date", "pickup_hour": "int", "ride_duration_minutes": "double", "ride_distance_km": "double", "total_fare": "decimal(18,2)", "city": "string", "vehicle_type": "string"},
    "dim_drivers": SOURCE_COLUMNS["drivers"],
    "dim_passengers": SOURCE_COLUMNS["passengers"],
    "agg_daily_rides": {"pickup_date": "date", "total_rides": "bigint", "completed_rides": "bigint", "cancelled_rides": "bigint", "total_revenue": "decimal(18,2)", "total_tips": "decimal(18,2)", "total_fare_with_tips": "decimal(18,2)", "avg_fare": "double", "avg_duration_minutes": "double", "avg_distance_km": "double", "completion_rate": "double"},
    "agg_driver_performance": {"driver_id": "string", "name": "string", "city": "string", "vehicle_type": "string", "rating": "double", "is_active": "boolean", "total_trips": "bigint", "completed_trips": "bigint", "total_earnings": "decimal(18,2)", "total_tips": "decimal(18,2)", "avg_trip_duration_minutes": "double", "avg_trip_distance_km": "double", "completion_rate": "double"},
    "agg_demand_patterns": {"pickup_date": "date", "pickup_hour": "int", "ride_count": "bigint", "completed_rides": "bigint", "total_revenue": "decimal(18,2)"},
}
