"""Facts include all ride statuses; revenue is recognized only for completed rides."""
from pyspark.sql import functions as F
from spark.jobs.table_specs import GOLD_COLUMNS


def build_gold(silver):
    drivers = silver["drivers"]
    passengers = silver["passengers"]
    rides = silver["rides"]
    facts = rides.join(drivers.select("driver_id", "city", "vehicle_type"), "driver_id", "inner")
    done = F.col("ride_status") == "completed"
    zero = F.lit(0).cast("decimal(18,2)")
    daily = facts.groupBy("pickup_date").agg(
        F.count("*").alias("total_rides"),
        F.sum(F.when(done, 1).otherwise(0)).alias("completed_rides"),
        F.sum(F.when(F.col("ride_status") == "cancelled", 1).otherwise(0)).alias("cancelled_rides"),
        F.sum(F.when(done, F.col("fare_amount")).otherwise(zero)).alias("total_revenue"),
        F.sum(F.when(done, F.col("tip_amount")).otherwise(zero)).alias("total_tips"),
        F.sum(F.when(done, F.col("total_fare")).otherwise(zero)).alias("total_fare_with_tips"),
        F.avg(F.when(done, F.col("fare_amount"))).alias("avg_fare"),
        F.avg(F.when(done, F.col("ride_duration_minutes"))).alias("avg_duration_minutes"),
        F.avg(F.when(done, F.col("ride_distance_km"))).alias("avg_distance_km"),
    ).withColumn("completion_rate", F.col("completed_rides") * 100.0 / F.col("total_rides"))
    performance = facts.groupBy("driver_id").agg(
        F.count("*").alias("total_trips"),
        F.sum(F.when(done, 1).otherwise(0)).alias("completed_trips"),
        F.sum(F.when(done, F.col("fare_amount")).otherwise(zero)).alias("total_earnings"),
        F.sum(F.when(done, F.col("tip_amount")).otherwise(zero)).alias("total_tips"),
        F.avg(F.when(done, F.col("ride_duration_minutes"))).alias("avg_trip_duration_minutes"),
        F.avg(F.when(done, F.col("ride_distance_km"))).alias("avg_trip_distance_km"),
    )
    performance = drivers.join(performance, "driver_id", "left").fillna(0, subset=["total_trips", "completed_trips", "total_earnings", "total_tips"])
    performance = performance.withColumn("completion_rate", F.when(F.col("total_trips") > 0, F.col("completed_trips") * 100.0 / F.col("total_trips")))
    demand = facts.groupBy("pickup_date", "pickup_hour").agg(
        F.count("*").alias("ride_count"),
        F.sum(F.when(done, 1).otherwise(0)).alias("completed_rides"),
        F.sum(F.when(done, F.col("fare_amount")).otherwise(zero)).alias("total_revenue"),
    )
    frames = {"fact_rides": facts, "dim_drivers": drivers, "dim_passengers": passengers,
              "agg_daily_rides": daily, "agg_driver_performance": performance, "agg_demand_patterns": demand}
    return {name: df.select(*[F.col(c).cast(t).alias(c) for c, t in GOLD_COLUMNS[name].items()]) for name, df in frames.items()}
