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

import json
import os
import time
import requests

#Open-Meteo: weather of past days
BASE_URL = "https://archive-api.open-meteo.com/v1/archive"


DATE_FROM = "2026-06-01"
DATE_TO = "2026-09-01"

#one point for every borough, the names are the same as in the taxi zone table
PLACES = {
    "Manhattan": (40.7831, -73.9712),
    "Brooklyn": (40.6782, -73.9442),
    "Queens": (40.7282, -73.7949),
    "Bronx": (40.8448, -73.8648),
    "Staten Island": (40.5795, -74.1502),
}

FIELDS = ["temperature_2m", "apparent_temperature", "relative_humidity_2m", "precipitation",
          "wind_speed_10m", "surface_pressure", "cloud_cover", "weather_code"]

# folder for the raw JSON files
RAW_FOLDER = "/lakehouse/default/Files/raw/openmeteo"


def api_get(params):
    """Send ONE request to the Open-Meteo API and return the JSON answer as a dictionary."""
    for attempt in range(5):                  # try at most 5 times
        response = requests.get(BASE_URL, params=params, timeout=120)

        if response.status_code == 429:       # 429 = too many requests: wait one minute, try again
            time.sleep(60)
            continue
        if response.status_code >= 500:       # 5xx = temporary server problem: wait, try again
            time.sleep(10)
            continue
        if response.status_code != 200:       # any other error: show it, then stop
            print(response.status_code, response.text[:200])
        response.raise_for_status()
        return response.json()

    raise RuntimeError("Request failed 5 times")


def to_float(value):
    """Convert a number to float, but keep None as None."""
    if value is None:
        return None
    return float(value)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

os.makedirs(RAW_FOLDER, exist_ok=True)
hour_rows = []

for borough, (latitude, longitude) in PLACES.items():
    answer = api_get({
        "latitude": latitude,
        "longitude": longitude,
        "start_date": DATE_FROM,
        "end_date": DATE_TO,
        "hourly": ",".join(FIELDS),
        "timezone": "GMT",
    })

    file_name = borough.lower().replace(" ", "_") + ".json"
    with open(f"{RAW_FOLDER}/{file_name}", "w") as raw_file:
        json.dump(answer, raw_file)

    hourly = answer["hourly"]
    for i in range(len(hourly["time"])):
        hour_rows.append((
            borough,
            latitude,
            longitude,
            hourly["time"][i],
            to_float(hourly["temperature_2m"][i]),
            to_float(hourly["apparent_temperature"][i]),
            to_float(hourly["relative_humidity_2m"][i]),
            to_float(hourly["precipitation"][i]),
            to_float(hourly["wind_speed_10m"][i]),
            to_float(hourly["surface_pressure"][i]),
            to_float(hourly["cloud_cover"][i]),
            to_float(hourly["weather_code"][i]),
        ))

    print(f"{borough}: {len(hourly['time'])} hours")

print("Total rows:", len(hour_rows))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# save as a Delta table and check the result
def save_table(rows, schema, table_name):
    """Turn a list of rows into a Spark DataFrame and save it as a Delta table."""
    df = spark.createDataFrame(rows, schema)
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_name)
    print(table_name, "saved:", len(rows), "rows")


save_table(
    hour_rows,
    "borough string, latitude double, longitude double, time_utc string, "
    "temperature_2m double, apparent_temperature double, relative_humidity_2m double, precipitation double, "
    "wind_speed_10m double, surface_pressure double, cloud_cover double, weather_code double",
    "openmeteo_hours_raw",
)

#saving; row counts, dates and values
spark.sql("""
    SELECT borough,
           COUNT(*)                      AS row_count,
           MIN(time_utc)                 AS first_hour,
           MAX(time_utc)                 AS last_hour,
           ROUND(AVG(temperature_2m), 1) AS avg_temperature,
           ROUND(SUM(precipitation), 1)  AS total_precipitation
    FROM openmeteo_hours_raw
    GROUP BY borough
    ORDER BY borough
""").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
