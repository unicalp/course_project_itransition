# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "4846a72e-4ce4-4b7b-9945-827654653066",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "cda7e592-8a7b-455c-bc76-940fae1bdc29",
# META       "known_lakehouses": [
# META         {
# META           "id": "4846a72e-4ce4-4b7b-9945-827654653066"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F

#raw table
BRONZE_HOURS_TABLE = "openmeteo_hours_raw"

silver_lakehouse = notebookutils.lakehouse.get("lh_silver")
SILVER_TABLES = (
    "abfss://" + silver_lakehouse.workspaceId
    + "@onelake.dfs.fabric.microsoft.com/" + silver_lakehouse.id
    + "/Tables/dbo"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#helper functions

def save_silver_table(df, table_name):
    """Save a DataFrame as a Delta table in the Silver lakehouse. An old version is replaced."""
    table_path = SILVER_TABLES + "/" + table_name
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(table_path)
    print(table_name, "saved")


def read_silver_table(table_name):
    """Read a Delta table back from the Silver lakehouse."""
    return spark.read.format("delta").load(SILVER_TABLES + "/" + table_name)

# A) quality limits.
MIN_TEMPERATURE_C = -40       # in °C. The records of New York are about -26 and 41,
MAX_TEMPERATURE_C = 50        # so a value outside of these limits is treated as an error.
MAX_PRECIPITATION_MM = 100    # in mm per hour. The record of New York is about 80 mm in one hour.

# B) the months of the taxi data, as New York local days
FIRST_DAY = "2026-06-01"
LAST_DAY = "2026-08-31"

# C) we work with New York local time, like in the taxi data
LOCAL_TIMEZONE = "America/New_York"
spark.conf.set("spark.sql.session.timeZone", "UTC")

# D) WMO weather codes as words (the same list as in my weather job)
WEATHER_TEXT = {
    0: "Clear sky", 1: "Mainly clear", 2: "Partly cloudy", 3: "Overcast",
    45: "Fog", 48: "Rime fog",
    51: "Light drizzle", 53: "Drizzle", 55: "Dense drizzle",
    56: "Freezing drizzle", 57: "Freezing drizzle",
    61: "Light rain", 63: "Rain", 65: "Heavy rain",
    66: "Freezing rain", 67: "Freezing rain",
    71: "Light snow", 73: "Snow", 75: "Heavy snow", 77: "Snow grains",
    80: "Light showers", 81: "Showers", 82: "Violent showers",
    85: "Snow showers", 86: "Heavy snow showers",
    95: "Thunderstorm", 96: "Thunderstorm with hail", 97: "Thunderstorm", 99: "Thunderstorm with hail",
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Standardization and quality check

raw_hours = spark.table(BRONZE_HOURS_TABLE).dropDuplicates(["borough", "time_utc"])

#turn text time into a real timestamp and give the columns short names with the unit
hours = raw_hours.select(
    "borough",
    F.to_timestamp("time_utc").alias("time_utc"),
    F.col("temperature_2m").alias("temperature_c"),
    F.col("apparent_temperature").alias("feels_like_c"),
    F.col("relative_humidity_2m").alias("humidity_pct"),
    F.col("precipitation").alias("precipitation_mm"),
    F.col("wind_speed_10m").alias("wind_speed_kmh"),
    F.col("surface_pressure").alias("pressure_hpa"),
    F.col("cloud_cover").alias("cloud_cover_pct"),
    F.col("weather_code").cast("int").alias("weather_code"),
)

#add the New York local date and hour. The taxi data uses local time,
local_time = F.from_utc_timestamp("time_utc", LOCAL_TIMEZONE)
hours = hours.withColumn("weather_date", F.to_date(local_time))
hours = hours.withColumn("weather_hour", F.hour(local_time))

#give every row a quality mark: "ok" or the reason why it is bad
bad_temperature = (F.col("temperature_c") < MIN_TEMPERATURE_C) | (F.col("temperature_c") > MAX_TEMPERATURE_C)
bad_precipitation = (F.col("precipitation_mm") < 0) | (F.col("precipitation_mm") > MAX_PRECIPITATION_MM)
checked_hours = hours.withColumn(
    "quality_check",
    F.when(F.col("time_utc").isNull(), "missing_time")
    .when(~F.col("weather_date").between(FIRST_DAY, LAST_DAY), "outside_period")
    .when(F.col("temperature_c").isNull(), "missing_value")
    .when(bad_temperature, "bad_temperature")
    .when(bad_precipitation, "bad_precipitation")
    .otherwise("ok"),
)


quality_report = checked_hours.groupBy("borough", "quality_check").agg(F.count("*").alias("row_count"))
save_silver_table(quality_report, "weather_quality_report")
read_silver_table("weather_quality_report").orderBy("borough", "quality_check").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Clean, enrich and save

clean_hours = checked_hours.filter(F.col("quality_check") == "ok")

codes = spark.createDataFrame(list(WEATHER_TEXT.items()), "weather_code int, weather_text string")
clean_hours = clean_hours.join(codes, "weather_code", "left")

clean_hours = clean_hours.withColumn("is_wet", F.col("precipitation_mm") > 0)

clean_hours = clean_hours.select(
    "borough", "time_utc", "weather_date", "weather_hour",
    "temperature_c", "feels_like_c", "humidity_pct", "precipitation_mm",
    "wind_speed_kmh", "pressure_hpa", "cloud_cover_pct",
    "weather_code", "weather_text", "is_wet",
)
save_silver_table(clean_hours, "weather_hourly")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#checking the result
hours = read_silver_table("weather_hourly")

hours.groupBy("borough").agg(
    F.count("*").alias("row_count"),
    F.min("weather_date").alias("first_day"),
    F.max("weather_date").alias("last_day"),
    F.round(F.avg("temperature_c"), 1).alias("avg_temperature_c"),
    F.round(F.sum("precipitation_mm"), 1).alias("precipitation_mm"),
    F.sum(F.col("is_wet").cast("int")).alias("wet_hours"),
).orderBy("borough").show(truncate=False)

duplicates = hours.groupBy("borough", "time_utc").count().filter(F.col("count") > 1).count()
print("Rows:", hours.count(), "| duplicate borough hours:", duplicates)

trips = (
    read_silver_table("taxi_trips")
    .join(read_silver_table("taxi_zones"), F.col("pickup_location_id") == F.col("location_id"))
    .groupBy("borough", F.col("pickup_date").alias("weather_date"), F.col("pickup_hour").alias("weather_hour"))
    .agg(F.count("*").alias("trips"))
)
hours_with_trips = hours.join(trips, ["borough", "weather_date", "weather_hour"], "left").fillna(0, subset=["trips"])
hours_with_trips.groupBy("borough", "is_wet").agg(
    F.count("*").alias("hours"),
    F.round(F.avg("trips"), 1).alias("trips_per_hour"),
).orderBy("borough", "is_wet").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
