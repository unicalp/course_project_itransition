# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

from pyspark.sql import functions as F

silver = "nyc_monility.lh_silver.dbo."
bronze = "nyc_monility.lh_bronze.dbo."

print("1. the two quality reports")
spark.table(silver + "air_quality_report").show(50, truncate=False)
spark.table(silver + "taxi_quality_report").show(50, truncate=False)

print("2. air_hourly by parameter")
air = spark.table(silver + "air_hourly")
air.groupBy("parameter", "unit").agg(
    F.count("*").alias("rows"), F.countDistinct("sensor_id").alias("sensors"),
    F.min("value").alias("min"), F.round(F.avg("value"), 2).alias("mean"), F.max("value").alias("max"),
    F.expr("percentile_approx(value, array(0.05, 0.5, 0.95))").alias("p5_p50_p95"),
    F.min("percent_coverage").alias("min_coverage"), F.max("percent_coverage").alias("max_coverage"),
    F.min("measured_at_utc").alias("first"), F.max("measured_at_utc").alias("last"),
).show(truncate=False)
print("duplicates:", air.count() - air.dropDuplicates(["sensor_id", "measured_at_utc"]).count())

print("3. openaq_hours_raw by parameter")
raw = spark.table(bronze + "openaq_hours_raw")
raw.groupBy("parameter", "units").agg(
    F.count("*").alias("rows"),
    F.sum(F.col("value").isNull().cast("int")).alias("null_values"),
    F.sum((F.col("value") < 0).cast("int")).alias("negative"),
    F.min("value").alias("min"), F.max("value").alias("max"),
    F.min("percent_coverage").alias("min_coverage"), F.max("percent_coverage").alias("max_coverage"),
).show(truncate=False)
print("duplicates:", raw.count() - raw.dropDuplicates(["sensor_id", "datetime_from_utc"]).count())

print("4. taxi_trips")
taxi = spark.table(silver + "taxi_trips")
taxi.select("trip_distance_miles", "fare_amount", "tip_amount", "total_amount", "trip_minutes", "passenger_count") \
    .summary("min", "5%", "50%", "mean", "95%", "max").show(truncate=False)
taxi.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in taxi.columns]).show(truncate=False)
for column in ["source_month", "vendor_id", "payment_type"]:
    taxi.groupBy(column).count().orderBy(column).show(truncate=False)

print("5. fx_daily")
spark.table(silver + "fx_daily").summary("count", "min", "mean", "max").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
