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

%pip install great_expectations==1.25.0 -q

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import html
import json
import os
import sys
import time
from datetime import datetime, timezone

import pandas as pd
import requests

os.environ["GX_ANALYTICS_ENABLED"] = "False"   # GX sends anonymous usage statistics by default, I turn it off
import great_expectations as gx
import great_expectations.expectations as gxe
from great_expectations.data_context.types.base import ProgressBarsConfig
from great_expectations.expectations.row_conditions import Column

#Lakehouses of the project have schemas, so a table name has 4 parts: workspace.lakehouse.schema.table
SILVER = "nyc_monility.lh_silver.dbo"
BRONZE = "nyc_monility.lh_bronze.dbo"

#bot token and my chat id are in gittignore in lakehouse.
CONFIG_FILE = "/lakehouse/default/Files/config/telegram_bot.txt"

TAXI_SAMPLE = 0.10     # the taxi checks run on a random 10% of the trips
LISTEN_MINUTES = 30    # how long the bot waits for messages

spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")   # toPandas() is much faster with Arrow

# GX keeps the checks and the results in memory here, it does not write files
context = gx.get_context(mode="ephemeral")
context.variables.progress_bars = ProgressBarsConfig(globally=False)   # no progress bars in the output

print("Python", sys.version.split()[0], "| pandas", pd.__version__, "| Spark", spark.version, "| GX", gx.__version__)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# GX checks pandas tables here, so every function reads a Spark table and gives it back as pandas.

def load_air():
    # the cleaned hourly measurements
    table = spark.table(f"{SILVER}.air_hourly")
    return table.select("sensor_id", "parameter", "unit", "value", "measured_at_utc", "percent_coverage").toPandas()


def load_air_raw():
    # The same measurements before the cleaning. Two columns have other names in the raw table.
    # I rename them, so the same checks can run on both tables.
    table = spark.table(f"{BRONZE}.openaq_hours_raw")
    return table.selectExpr("sensor_id", "parameter", "units as unit", "value",
                            "datetime_from_utc as measured_at_utc", "percent_coverage").toPandas()


def load_taxi():
    # 10 million trips are too many for pandas, so I take a random part of the table.
    # With a seed the same rows are taken on every run, if the table did not change.
    table = spark.table(f"{SILVER}.taxi_trips")
    columns = ["source_month", "vendor_id", "pickup_datetime", "dropoff_datetime",
               "pickup_location_id", "dropoff_location_id", "passenger_count", "payment_type",
               "trip_distance_miles", "trip_minutes", "fare_amount", "tip_amount", "total_amount"]
    return table.select(columns).sample(fraction=TAXI_SAMPLE, seed=42).toPandas()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#For a check of one parameter only: GX takes only the rows where the condition is true
ONLY_PM25 = Column("parameter") == "pm25"
ONLY_NO2 = Column("parameter") == "no2"

#air quality: the same checks for the clean table and for the raw table 
air_checks = [gxe.ExpectTableRowCountToBeBetween(min_value=50000, description="the table has 50,000 rows or more")]

# nulls: one check for every column of the list
for name in ["sensor_id", "parameter", "unit", "value", "measured_at_utc"]:
    air_checks.append(gxe.ExpectColumnValuesToNotBeNull(column=name, description=f"{name} is filled"))

air_checks += [
    # rules for the values
    gxe.ExpectColumnValuesToBeInSet(column="parameter", value_set=["pm25", "no2"],
                                    description="parameter is pm25 or no2"),
    gxe.ExpectColumnValuesToBeInSet(column="unit", value_set=["µg/m³", "ppb"],
                                    description="unit is µg/m³ or ppb"),
    gxe.ExpectColumnValuesToBeBetween(column="value", min_value=0,
                                      description="value is not negative"),
    gxe.ExpectColumnValuesToBeBetween(column="percent_coverage", min_value=75,
                                      description="percent_coverage is 75 or more"),
    gxe.ExpectCompoundColumnsToBeUnique(column_list=["sensor_id", "measured_at_utc"],
                                        description="one row per sensor and hour"),

    # distributions: the limits are around the numbers of my data (June - August 2026)
    gxe.ExpectColumnMeanToBeBetween(column="value", min_value=8, max_value=16, row_condition=ONLY_PM25,
                                    description="PM2.5 mean is from 8 to 16 µg/m³"),
    gxe.ExpectColumnQuantileValuesToBeBetween(
        column="value", row_condition=ONLY_PM25,
        quantile_ranges={"quantiles": [0.05, 0.5, 0.95], "value_ranges": [[0, 2], [5, 11], [20, 40]]},
        description="PM2.5 quantiles 5% / 50% / 95% are in 0-2 / 5-11 / 20-40"),
    gxe.ExpectColumnMeanToBeBetween(column="value", min_value=8, max_value=18, row_condition=ONLY_NO2,
                                    description="NO2 mean is from 8 to 18 ppb"),
]
air_suite = gx.ExpectationSuite(name="air quality", expectations=air_checks)

#taxi trips
taxi_checks = []
for name in ["pickup_datetime", "dropoff_datetime", "pickup_location_id", "dropoff_location_id",
             "passenger_count", "payment_type", "trip_distance_miles", "fare_amount", "total_amount"]:
    taxi_checks.append(gxe.ExpectColumnValuesToNotBeNull(column=name, description=f"{name} is filled"))

taxi_checks += [
    # rules for the values
    gxe.ExpectColumnValuesToBeBetween(column="passenger_count", min_value=0, max_value=9,
                                      description="passenger_count is from 0 to 9"),
    gxe.ExpectColumnValuesToBeBetween(column="trip_distance_miles", min_value=0, max_value=100, strict_min=True,
                                      description="trip_distance_miles is above 0 and not above 100"),
    gxe.ExpectColumnValuesToBeBetween(column="trip_minutes", min_value=0, max_value=360, strict_min=True,
                                      description="trip_minutes is above 0 and not above 360"),
    gxe.ExpectColumnValuesToBeBetween(column="fare_amount", min_value=0,
                                      description="fare_amount is not negative"),
    gxe.ExpectColumnValuesToBeBetween(column="tip_amount", min_value=0,
                                      description="tip_amount is not negative"),
    gxe.ExpectColumnValuesToBeBetween(column="total_amount", min_value=0, strict_min=True,
                                      description="total_amount is above 0"),
    gxe.ExpectColumnValuesToBeInSet(column="payment_type", value_set=[0, 1, 2, 3, 4, 5, 6],
                                    description="payment_type is a code from 0 to 6"),
    gxe.ExpectColumnValuesToBeInSet(column="vendor_id", value_set=[1, 2, 6, 7],
                                    description="vendor_id is 1, 2, 6 or 7"),
    gxe.ExpectColumnValuesToBeBetween(column="pickup_location_id", min_value=1, max_value=265,
                                      description="pickup_location_id is a taxi zone (1-265)"),
    gxe.ExpectColumnValuesToBeBetween(column="dropoff_location_id", min_value=1, max_value=265,
                                      description="dropoff_location_id is a taxi zone (1-265)"),
    gxe.ExpectColumnValuesToMatchRegex(column="source_month", regex=r"^\d{4}-\d{2}$",
                                       description="source_month looks like 2026-06"),
    gxe.ExpectColumnPairValuesAToBeGreaterThanB(column_A="dropoff_datetime", column_B="pickup_datetime",
                                                description="dropoff is after pickup"),

    # distributions: the limits are around the numbers of my data (June - August 2026)
    gxe.ExpectColumnMeanToBeBetween(column="fare_amount", min_value=18, max_value=25,
                                    description="mean fare is from 18 to 25 dollars"),
    gxe.ExpectColumnMedianToBeBetween(column="trip_distance_miles", min_value=1.5, max_value=2.5,
                                      description="median distance is from 1.5 to 2.5 miles"),
    gxe.ExpectColumnQuantileValuesToBeBetween(
        column="trip_minutes",
        quantile_ranges={"quantiles": [0.05, 0.5, 0.95], "value_ranges": [[3, 5.5], [12, 17], [35, 50]]},
        description="trip_minutes quantiles 5% / 50% / 95% are in 3-5.5 / 12-17 / 35-50"),
    # KL divergence is one number that shows how different two distributions are (0 = the same).
    # The weights are the shares of the payment types 0-4 in my data.
    # With the limit 0.02 the check fails when a share moves by about 9 points (type 0 from 26% to 35%).
    gxe.ExpectColumnKLDivergenceToBeLessThan(
        column="payment_type", threshold=0.02,
        partition_object={"values": [0, 1, 2, 3, 4], "weights": [0.26, 0.6385, 0.0965, 0.0018, 0.0032]},
        description="payment type shares are close to the usual shares (KL divergence under 0.02)"),
]
taxi_suite = gx.ExpectationSuite(name="taxi trips", expectations=taxi_checks)

print(len(air_checks), "checks for air quality,", len(taxi_checks), "checks for taxi trips")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#The reports that the bot can make: which table, how to load it and which checks run on it
REPORTS = {
    "air": {"title": "air quality", "table": f"{SILVER}.air_hourly",
            "load": load_air, "suite": air_suite, "note": ""},
    "raw": {"title": "air quality, raw data", "table": f"{BRONZE}.openaq_hours_raw",
            "load": load_air_raw, "suite": air_suite, "note": ""},
    "taxi": {"title": "taxi trips", "table": f"{SILVER}.taxi_trips",
             "load": load_taxi, "suite": taxi_suite, "note": f"(a random {TAXI_SAMPLE:.0%} of the table)"},
}

STYLE = ("body {font-family: Arial; margin: 24px} table {border-collapse: collapse} "
         "td, th {border: 1px solid #999; padding: 4px 10px; text-align: left} .failed {background: #f6c4c4}")


def short(value):
    #value as a short text: numbers with 4 decimals or less
    if isinstance(value, float):
        return str(round(value, 4))
    if isinstance(value, (list, tuple)):
        return " / ".join(short(part) for part in value)
    return str(value)


def describe(check):
    #What GX found for one check, as a text
    found = check.result
    if "unexpected_count" in found:
        #checking of every row: GX counts the rows that break the rule and gives some of the bad values
        if found["unexpected_count"] == 0:
            return "all rows are OK"
        # .3g = 3 significant digits: 25.9, 0.792, 0.004
        text = f"{found['unexpected_count']:,} rows ({found['unexpected_percent'] or 0:.3g}%) break this rule"
        examples = []
        for value in found.get("partial_unexpected_list", []):
            example = short(value)
            if example not in examples and example not in ("nan", "None", "NaT", "<NA>"):   # no repeats, no empty values
                examples.append(example)
        if examples:
            text += ", for example: " + ", ".join(examples[:3])
        return text
    if "observed_value" in found:
        # a check of one number of the whole column or table: mean, quantiles, row count
        value = found["observed_value"]
        if isinstance(value, dict):
            value = value["values"]          # quantiles come as {"quantiles": [...], "values": [...]}
        return "the value in the data is " + short(value)
    return "the check could not run"


def make_report(name):
    report = REPORTS[name]
    df = report["load"]()
    batch = context.data_sources.pandas_default.read_dataframe(df)   # give the table to GX
    result = batch.validate(report["suite"])                         # run all checks of the suite

    # GX gives the results in another order, so I find the result of a check by its description
    by_description = {check.expectation_config.description: check for check in result.results}
    rows = []
    for expectation in report["suite"].expectations:
        check = by_description[expectation.description]
        rows.append({"Check": expectation.description,
                     "Result": "passed" if check.success else "FAILED",
                     "What GX found": describe(check)})
    table = pd.DataFrame(rows)
    failed = table[table["Result"] == "FAILED"]

    head = [f"Table: <code>{report['table']}</code>",
            f"Rows checked: {len(df):,} {report['note']}".strip(),
            f"Checks: {len(table) - len(failed)} passed, {len(failed)} failed"]

    # the short report for the Telegram message: the numbers and the failed checks
    lines = [f"<b>Data quality report: {report['title']}</b>"] + head + [""]
    if failed.empty:
        lines.append(" All checks passed.")
    for _, row in failed.iterrows():
        lines.append(f" {html.escape(row['Check'])}: {html.escape(row['What GX found'])}")
    message = "\n".join(lines)

    # the full report: one HTML page with all checks in a table
    created = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    page = (f"<html><head><meta charset='utf-8'><style>{STYLE}</style></head><body>"
            f"<h2>Data quality report: {report['title']}</h2>"
            f"<p>{'<br>'.join(head)}<br>Created: {created} with Great Expectations {gx.__version__}</p>"
            f"{table.to_html(index=False)}</body></html>")
    page = page.replace("<td>FAILED</td>", "<td class='failed'>FAILED</td>")
    return message, page

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# A try without Telegram. The raw air table should fail some checks.
message, page = make_report("raw")
print(message)
displayHTML(page)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# The file has two lines: the bot token and my chat id
with open(CONFIG_FILE, encoding="utf-8-sig") as file:
    BOT_TOKEN, CHAT_ID = file.read().split()
API = "https://api.telegram.org/bot" + BOT_TOKEN

# Buttons under the message field in Telegram. A press sends the text of the button as a message.
BUTTONS = [["Air quality", "Raw air data"], ["Taxi trips", "All tables"]]


def call_telegram(method, data=None, files=None, wait=30):
    # The address has the token in it, and an error of requests shows the full addres
    try:
        answer = requests.post(f"{API}/{method}", data=data, files=files, timeout=wait).json()
    except requests.RequestException as error:
        print("Telegram call failed:", method, type(error).__name__)
        return None
    if not answer.get("ok"):
        print("Telegram error:", method, answer.get("description"))
        return None
    return answer["result"]


def send_text(text):
    keyboard = json.dumps({"keyboard": BUTTONS, "resize_keyboard": True})
    call_telegram("sendMessage", {"chat_id": CHAT_ID, "text": text, "parse_mode": "HTML", "reply_markup": keyboard})


def send_file(file_name, content):
    call_telegram("sendDocument", {"chat_id": CHAT_ID},
                  files={"document": (file_name, content.encode("utf-8"), "text/html")})


bot = call_telegram("getMe")
if bot is None:
    raise ValueError("The bot token in telegram_bot.txt does not work")
print("Connected to the bot:", bot["username"])
send_text("Hello! The data quality bot is connected.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#What I can send to the bot (a command or the text of a button) and which reports it starts
COMMANDS = {
    "/air": ["air"], "air quality": ["air"],
    "/raw": ["raw"], "raw air data": ["raw"],
    "/taxi": ["taxi"], "taxi trips": ["taxi"],
    "/all": ["air", "raw", "taxi"], "all tables": ["air", "raw", "taxi"],
}

HELP = ("I check the data of the NYC project with Great Expectations.\n"
        "Press a button or send a command:\n"
        "/air - air quality, clean data\n"
        "/raw - air quality, raw data\n"
        "/taxi - taxi trips\n"
        "/all - all three reports\n"
        "/stop - stop the bot")


def send_report(name):
    send_text(f"Checking {REPORTS[name]['title']}...")
    try:
        message, page = make_report(name)
    except Exception as error:
        # the bot must not stop when one report fails
        print("The report failed:", name, type(error).__name__, str(error)[:300])
        send_text(f"I could not make the report: {type(error).__name__}")
        return
    send_text(message)
    created = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    send_file(f"quality_{name}_{created}.html", page)


#Messages that came before the start are not answered: offset -1 gives only the last old message
old = call_telegram("getUpdates", {"offset": -1}) or []
next_id = old[-1]["update_id"] + 1 if old else None

send_text(HELP)
print("The bot is listening for", LISTEN_MINUTES, "minutes")
stop_time = time.time() + LISTEN_MINUTES * 60
listening = True
while listening and time.time() < stop_time:
    # Long polling: Telegram keeps the request open for up to 25 seconds and answers at once when a message comes
    updates = call_telegram("getUpdates", {"offset": next_id, "timeout": 25}, wait=40)
    if updates is None:
        time.sleep(5)
        continue
    for update in updates:
        next_id = update["update_id"] + 1          # this message is done, Telegram will not give it again
        incoming = update.get("message", {})
        if str(incoming.get("chat", {}).get("id")) != CHAT_ID:
            continue                               #bot answers only me
        text = incoming.get("text", "").strip().lower()
        print(datetime.now(timezone.utc).strftime("%H:%M:%S"), "message:", text)
        if text == "/stop":
            listening = False
            break                                  #messages after /stop are not answered
        elif text in COMMANDS:
            for name in COMMANDS[text]:
                send_report(name)
        else:
            send_text(HELP)

send_text("The bot is stopped. Run the last cell of the notebook to start it again.")
print("The bot is stopped")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
