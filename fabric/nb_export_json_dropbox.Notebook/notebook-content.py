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
# META     },
# META     "warehouse": {
# META       "default_warehouse": "ae49b158-fa5e-481d-b63c-138f9e9f6d9e",
# META       "known_warehouses": [
# META         {
# META           "id": "ae49b158-fa5e-481d-b63c-138f9e9f6d9e",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import json
from datetime import datetime,timezone

import requests
import com.microsoft.spark.fabric
from com.microsoft.spark.fabric.Constants import Constants

GOLD_VIEW = "wh_gold.dbo.vw_DailyCityOverview"
DATE_FROM = "2026-08-01"    #FIRST DAY IN THE FILE
DATE_TO = "2026-08-07"      #LASY DAY IN THE FILE
REPORT_COLUMNS = ["full_date", "day_name", "trip_count", "revenue_usd", "revenue_eur", "avg_fare_usd", "avg_pm25", "avg_no2_ppb" ]
NUMBER_COLUMNS = ["revenue_usd", "revenue_eur", "avg_fare_usd", "avg_pm25", "avg_no2_ppb"]

TOKEN_FILE = "/lakehouse/default/Files/config/dropbox_token.txt"
DROPBOX_FOLDER = "/reports"              # folder inside the Dropbox app folder

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

daily = spark.read.synapsesql(GOLD_VIEW).toPandas()

daily["full_date"] = daily["full_date"].astype(str)  # dates as text(like 2026-08-01)    
in_period = (daily["full_date"] >= DATE_FROM) & (daily["full_date"] <= DATE_TO)
daily = daily[in_period].sort_values("full_date")
if len(daily) == 0:
    raise ValueError("No rows in this period. Check DATE_FROM and DATE_TO.")
daily[NUMBER_COLUMNS] = daily[NUMBER_COLUMNS].astype(float).round(2)

# to_json writes a missing value as null, so the file is always valid JSON
rows = json.loads(daily[REPORT_COLUMNS].to_json(orient="records"))

report = {
    "report": "nyc_daily_overview",
    "period_from": DATE_FROM,
    "period_to": DATE_TO,
    "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"),
    "row_count": len(rows),
    "rows": rows,
}
json_text = json.dumps(report, indent=2)
print(json_text[:600])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

daily = spark.read.synapsesql(GOLD_VIEW).toPandas()

daily["full_date"] = daily["full_date"].astype(str)                  # dates as text, like 2026-08-01
in_period = (daily["full_date"] >= DATE_FROM) & (daily["full_date"] <= DATE_TO)
daily = daily[in_period].sort_values("full_date")
if len(daily) == 0:
    raise ValueError("No rows in this period. Check DATE_FROM and DATE_TO.")
daily[NUMBER_COLUMNS] = daily[NUMBER_COLUMNS].astype(float).round(2)

# to_json writes a missing value as null, so the file is always valid JSON
rows = json.loads(daily[REPORT_COLUMNS].to_json(orient="records"))

report = {
    "report": "nyc_daily_overview",
    "period_from": DATE_FROM,
    "period_to": DATE_TO,
    "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"),
    "row_count": len(rows),
    "rows": rows,
}
json_text = json.dumps(report, indent=2)
print(json_text[:600])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with open(TOKEN_FILE) as token_file:
    dropbox_token = token_file.read().strip()

# A new name on every run: the flow starts only for a new file
created_at = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
file_name = f"nyc_daily_{DATE_FROM}_{DATE_TO}_{created_at}.json"
upload_settings = {"path": DROPBOX_FOLDER + "/" + file_name, "mode": "add"}

response = requests.post(
    "https://content.dropboxapi.com/2/files/upload",
    headers={
        "Authorization": "Bearer " + dropbox_token,        # who I am
        "Dropbox-API-Arg": json.dumps(upload_settings),    # where to save the file
        "Content-Type": "application/octet-stream",        # the body is the file itself
    },
    data=json_text.encode("utf-8"),
    timeout=60,
)
if response.status_code != 200:
    print(response.status_code, response.text[:300])
response.raise_for_status()
print("Uploaded:", response.json()["path_display"], "|", response.json()["size"], "bytes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for lakehouse in ["lh_bronze", "lh_silver"]:
    namespace = f"nyc_monility.{lakehouse}.dbo"
    try:
        for row in spark.sql(f"show tables in {namespace}").collect():
            name = f"{namespace}.{row['tableName']}"
            df = spark.table(name)
            print(name, "-", df.count(), "rows")
            df.printSchema()
    except Exception as error:
        print(namespace, "ERROR:", str(error)[:400])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
