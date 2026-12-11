"""Runtime data validation: every critical check must pass before publication."""
from pyspark.sql import functions as F
from spark.jobs.table_specs import PRIMARY_KEYS, SOURCE_COLUMNS


def validate(tables):
    results = {}
    for name, df in tables.items():
        pk = PRIMARY_KEYS[name]
        nullable = {"dropoff_datetime", "dropoff_latitude", "dropoff_longitude"} if name == "rides" else set()
        null_expression = F.lit(False)
        for column in set(SOURCE_COLUMNS[name]) - nullable:
            null_expression = null_expression | F.col(column).isNull()
        results[f"{name}_null_or_invalid_type"] = df.filter(null_expression).count()
        results[f"{name}_duplicate_primary_key"] = df.groupBy(pk).count().filter("count > 1").count()
    rides = tables["rides"]
    results["rides_invalid_status_or_amount"] = rides.filter(
        ~F.col("ride_status").isin("completed", "cancelled", "in_progress")
        | (F.col("fare_amount") < 0) | (F.col("tip_amount") < 0)
        | (F.col("surge_multiplier") < 1)
        | ((F.col("ride_status") == "completed") & ((F.col("fare_amount") <= 0) | F.col("dropoff_datetime").isNull()))
    ).count()
    results["rides_invalid_coordinates_or_time"] = rides.filter(
        ~F.col("pickup_latitude").between(-90, 90) | ~F.col("pickup_longitude").between(-180, 180)
        | (F.col("dropoff_latitude").isNotNull() & ~F.col("dropoff_latitude").between(-90, 90))
        | (F.col("dropoff_longitude").isNotNull() & ~F.col("dropoff_longitude").between(-180, 180))
        | (F.col("dropoff_datetime") < F.col("pickup_datetime"))
    ).count()
    results["drivers_invalid_rating"] = tables["drivers"].filter(~F.col("rating").between(0, 5)).count()
    for table, key in [("drivers", "driver_id"), ("passengers", "passenger_id")]:
        results[f"rides_missing_{table}"] = rides.join(tables[table].select(key), key, "left_anti").count()
    return {"passed": all(value == 0 for value in results.values()), "invalid_counts": results}
