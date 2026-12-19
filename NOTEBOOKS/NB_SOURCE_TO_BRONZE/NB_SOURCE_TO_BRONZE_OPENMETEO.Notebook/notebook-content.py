# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6503345d-915f-4d13-b121-87704baa4bff",
# META       "default_lakehouse_name": "LH_BRONZE",
# META       "default_lakehouse_workspace_id": "5775af1d-5a1e-47c9-8299-76e40e2b1e0e",
# META       "known_lakehouses": [
# META         {
# META           "id": "6503345d-915f-4d13-b121-87704baa4bff"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Open-Meteo weather → Bronze
# 
# Downloads hourly weather for cities in the 7 grid regions and **appends** it to a Bronze table as raw JSON.
# 
# | Item | Detail |
# |---|---|
# | **Run by** | The weather Bronze pipeline, once per active `openmeteo` row in `WH_CONTROL.config.tbl_bronze` |
# | **Reads** | The Open-Meteo API. No API key needed |
# | **Writes** | `lh_bronze.openmeteo.tbl_weather_actual` or `lh_bronze.openmeteo.tbl_weather_forecast` |
# 
# | `source_api` | What it is | Why we need it |
# |---|---|---|
# | `archive` | The weather that **happened** | Are demand forecasts worse on very hot or cold days? |
# | `previous-runs` | The weather that was **predicted 24 hours before** | Was demand wrong because the weather forecast was wrong? |
# 
# **How it works:** it loads from a start date up to **midnight UTC of the day the pipeline started** (that midnight is not included), in windows of **up to 31 days**, all cities in one request.
# - `incremental`: the start is `cutoff_from` minus `buffer_hours`, rounded down to midnight.
# - `full`: the start is always `FULL_LOAD_START` (2022-01-01), whatever `cutoff_from` is.
# 
# **This notebook never changes `cutoff_from`.** The stored procedure `config.usp_update_bronze_cutoff` moves it forward, but only when every table in the pipeline succeeded.
# 
# **Licence:** Open-Meteo is free for **non-commercial** use only, and its data (CC BY 4.0) must be credited in the README.
# 
# ---
# ## 🚨 It failed. What do I do?
# 
# **1. Read the red `ERROR` lines under Step 7.** They say which step failed, for which dates, and what to check. If Step 7 never ran, the error is under the last step that did run.
# 
# **2. Find the message here:**
# 
# | Message contains | Meaning | Fix |
# |---|---|---|
# | `HTTP 429` | Too many requests. The notebook already waited over an hour, so it is probably the daily limit | Re-run tomorrow |
# | `HTTP 500`, `502`, `503`, `504` | Open-Meteo is having problems | Wait, then re-run. Nothing to fix on our side |
# | `HTTP 400` | Open-Meteo rejected the request. The reason is in the message | Check `ENDPOINTS` and `LOCATIONS` in Step 3 |
# | `ConnectTimeout`, `ReadTimeout`, `ConnectionError` | Could not reach Open-Meteo | Re-run. If it repeats, check whether open-meteo.com opens in a browser |
# | `Expected ... locations` or `Expected ... hours` | The answer is incomplete, so nothing from that window was saved | Re-run. If it repeats, open the same request in a browser |
# | `too far from` | The answer is for a different place than we asked for | Check the coordinates in `LOCATIONS` |
# | `Missing key value` | `primary_key_columns` names a column that isn't in the record | It must be `location_code,time` |
# | `This notebook only loads 'openmeteo'` | The config row has the wrong `source_system` | Fix `source_system` in `config.tbl_bronze` |
# | `Unknown source_api` | Not `archive` or `previous-runs` | Fix `source_api` in the config row |
# | `load_type must be` | Typo in config | Set it to `full` or `incremental` |
# | `buffer_hours cannot be negative` | Bad config value | Use 0 or more |
# | `Table names must start with 'tbl_'` | Bad `target_table` in config | Fix it in `config.tbl_bronze` |
# | `same location_code` | Two rows in `LOCATIONS` share a code | Make each code unique in Step 3 |
# | Warning `Table ... doesn't exist yet` | Normal on the first load. Otherwise the config name and the lakehouse table name differ | Check `target_table` against the lakehouse |
# 
# **A warning about empty hours is not a failure.** Open-Meteo has no forecast for 30 Dec 2023 to 19 Jan 2024, and no forecast of humidity, wind or sun before that. Those values stay empty.
# 
# **3. Re-run the pipeline. This is always safe.** A failed run does not move `cutoff_from`, so the next run loads the same dates again. Windows that were already saved get loaded twice, which is expected: Silver keeps only the latest copy of each `id`.
# 
# **After a `full` load:** `full` never moves `cutoff_from` and does not switch itself off. Set `load_type` back to `incremental` after one good run, or every run reloads all history into Bronze.
# 
# **Reload older dates:** move `cutoff_from` back in the `WH_CONTROL` warehouse, then run the pipeline:
# ```sql
# UPDATE config.tbl_bronze SET cutoff_from = '2026-11-01' WHERE source_system = 'openmeteo' AND target_table = 'tbl_weather_actual'
# ```


# MARKDOWN ********************

# ## Step 1: Parameters
# 
# The pipeline replaces these values. The ones below are only used when you run the notebook by hand.
# 
# ⚠️ This must stay marked as the **parameter cell** (cell menu **… → Toggle parameter cell**). Otherwise the pipeline's values are ignored.

# PARAMETERS CELL ********************

config_id = 3
source_system = "openmeteo"
source_api = "archive"               # "archive" = actual weather, "previous-runs" = predicted 24 hours before
primary_key_columns = "location_code,time"

target_lakehouse = "lh_bronze"
target_schema = "openmeteo"
target_table = "tbl_weather_actual"  # every Bronze table is named tbl_<name>

load_type = "incremental"            # "incremental" = from cutoff_from minus the buffer, "full" = from FULL_LOAD_START
cutoff_from = "2022-01-01T00:00:00"  # loaded up to here so far (UTC)
buffer_hours = 168                   # incremental only: how far back to re-load, to pick up corrections

run_id = ""       # the pipeline passes its run ID; blank means a manual run
run_started = ""  # the pipeline passes its start time; blank means now

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 2: Imports and logging
# 
# All log times are in **UTC**, the same as the data.

# CELL ********************

import json
import logging
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import requests
from pyspark.sql import functions as F

log = logging.getLogger("openmeteo_to_bronze")
log.setLevel(logging.INFO)
log.propagate = False
log.handlers.clear()  # stops duplicate lines when this cell is run twice

formatter = logging.Formatter("%(asctime)s UTC | %(levelname)-7s | %(message)s", "%Y-%m-%d %H:%M:%S")
formatter.converter = time.gmtime

handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(formatter)
log.addHandler(handler)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 3: Settings and parameter checks
# 
# **To add or remove a city, or a weather measure, change it here.**
# 
# - **New city:** set `load_type = 'full'` for both weather tables for one run, or it will have no history. Then set it back.
# - **New measure:** do the same, and add a column row for it in `config.tbl_silver`.
# 
# **How the cities were chosen:** large cities served by each grid operator. The operator's area is not the same as the state:
# - **Los Angeles** and **Sacramento** are not here, because their city utilities run their own grids outside CISO. Santa Ana stands for the Los Angeles area.
# - **Chicago** belongs to PJM, not MISO.

# CELL ********************

# ----- Open-Meteo settings -----
# One entry per source_api: where to ask, and which hourly measures to ask for
ENDPOINTS = {
    "archive": {
        "url": "https://archive-api.open-meteo.com/v1/archive",
        "measures": [
            "temperature_2m",        # °C
            "relative_humidity_2m",  # %
            "wind_speed_10m",        # km/h
            "shortwave_radiation",   # W/m², strength of the sun
        ],
    },
    "previous-runs": {
        "url": "https://previous-runs-api.open-meteo.com/v1/forecast",
        "measures": [  # _previous_day1 = as predicted 24 hours before
            "temperature_2m_previous_day1",
            "relative_humidity_2m_previous_day1",
            "wind_speed_10m_previous_day1",
            "shortwave_radiation_previous_day1",
        ],
    },
}

# respondent = the EIA region code, so weather can be joined to demand
LOCATIONS = [
    # location_code,        name,            respondent, latitude, longitude
    ("CISO_SANTA_ANA",     "Santa Ana",     "CISO", 33.75, -117.87),
    ("CISO_SAN_JOSE",      "San Jose",      "CISO", 37.34, -121.89),
    ("CISO_FRESNO",        "Fresno",        "CISO", 36.74, -119.79),
    ("ERCO_HOUSTON",       "Houston",       "ERCO", 29.76, -95.37),
    ("ERCO_DALLAS",        "Dallas",        "ERCO", 32.78, -96.80),
    ("ERCO_SAN_ANTONIO",   "San Antonio",   "ERCO", 29.42, -98.49),
    ("ISNE_BOSTON",        "Boston",        "ISNE", 42.36, -71.06),
    ("ISNE_HARTFORD",      "Hartford",      "ISNE", 41.77, -72.67),
    ("MISO_MINNEAPOLIS",   "Minneapolis",   "MISO", 44.98, -93.27),
    ("MISO_DETROIT",       "Detroit",       "MISO", 42.33, -83.05),
    ("MISO_ST_LOUIS",      "St. Louis",     "MISO", 38.63, -90.20),
    ("MISO_NEW_ORLEANS",   "New Orleans",   "MISO", 29.95, -90.07),
    ("NYIS_NEW_YORK",      "New York",      "NYIS", 40.71, -74.01),
    ("NYIS_BUFFALO",       "Buffalo",       "NYIS", 42.89, -78.88),
    ("PJM_PHILADELPHIA",   "Philadelphia",  "PJM",  39.95, -75.17),
    ("PJM_CHICAGO",        "Chicago",       "PJM",  41.88, -87.63),
    ("PJM_WASHINGTON",     "Washington",    "PJM",  38.91, -77.04),
    ("PJM_COLUMBUS",       "Columbus",      "PJM",  39.96, -83.00),
    ("SWPP_OKLAHOMA_CITY", "Oklahoma City", "SWPP", 35.47, -97.52),
    ("SWPP_KANSAS_CITY",   "Kansas City",   "SWPP", 39.10, -94.58),
]

# ----- Load settings -----
WINDOW_DAYS = 31    # download and save this many days at a time, to keep memory use small
PAUSE_SECONDS = 5   # wait between windows, to stay under Open-Meteo's limit per minute
MAX_ATTEMPTS = 5    # tries per request when Open-Meteo has a problem
RATE_LIMIT_WAITS = [60] + [600] * 7  # on "too many requests": wait 1 minute, then 10 minutes up to 7 times
FULL_LOAD_START = "2022-01-01"       # load_type "full" always starts here (UTC), whatever cutoff_from is

# ----- Locations -----
TARGET_TABLE = f"{target_lakehouse}.{target_schema}.{target_table}"

KEY_COLUMNS = [column.strip() for column in primary_key_columns.split(",")]
run_id = run_id or f"manual-{uuid.uuid4()}"

# ----- Stop now if a parameter is wrong -----
if source_system != "openmeteo":
    raise ValueError(f"This notebook only loads 'openmeteo', but source_system is '{source_system}'")
if source_api not in ENDPOINTS:
    raise ValueError(f"Unknown source_api '{source_api}'. Use one of {list(ENDPOINTS)}, or add it to ENDPOINTS in Step 3")
if load_type not in ("full", "incremental"):
    raise ValueError(f"load_type must be 'full' or 'incremental', but it is '{load_type}'")
if buffer_hours < 0:
    raise ValueError(f"buffer_hours cannot be negative, but it is {buffer_hours}")
if not target_table.startswith("tbl_"):
    raise ValueError(f"Table names must start with 'tbl_', but target_table is '{target_table}'. Fix it in config.tbl_bronze")

location_codes = [location[0] for location in LOCATIONS]
if len(set(location_codes)) != len(location_codes):
    raise ValueError("Two rows in LOCATIONS have the same location_code. Silver would mix them up")

API_URL = ENDPOINTS[source_api]["url"]
MEASURES = ENDPOINTS[source_api]["measures"]

log.info("Run ID      : %s", run_id)
log.info("Config ID   : %s", config_id)
log.info("Source      : %s (%d cities)", source_api, len(LOCATIONS))
log.info("Target      : %s", TARGET_TABLE)
log.info("Load type   : %s (cutoff_from %s, buffer %s hours)", load_type, cutoff_from, buffer_hours)

# ----- Warn if the table doesn't exist yet -----
# Normal on the very first load. On any other day it usually means config was
# renamed but the lakehouse table wasn't, and this run will start a new, mostly empty table.
try:
    spark.table(TARGET_TABLE).limit(0)
    log.info("Table exists: %s", TARGET_TABLE)
except Exception:
    log.warning("Table %s doesn't exist yet. It will be created now. "
                "If this source has loaded before, check the table name in config.tbl_bronze", TARGET_TABLE)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 4: Function to call the Open-Meteo API
# 
# Sends **one request** for all cities.
# 
# | Problem | What happens |
# |---|---|
# | Timeout or Open-Meteo server error | Tried again after 1, 2, 4 and 8 seconds |
# | Too many requests (`HTTP 429`) | Waits 1 minute, then 10 minutes up to 7 times. That is long enough for the hourly limit to reset |
# | Anything else, such as a wrong measure name | Fails straight away |
# 
# ⚠️ The limits are counted **per IP address**, and Fabric may share its address with other users. So a 429 can happen even if we sent very little.

# CELL ********************

def call_open_meteo(params):
    """Send one request and return the answer as a list with one item per city."""
    attempt = 1           # counts timeouts and server errors
    rate_limit_hits = 0   # counts "too many requests"

    while True:
        try:
            response = requests.get(API_URL, params=params, timeout=(10, 120))  # seconds to connect, to read
            if response.status_code == 200:
                answer = response.json()
                return answer if isinstance(answer, list) else [answer]  # one city comes back without a list
            problem = f"HTTP {response.status_code}: {response.text[:300]}"
            status = response.status_code
        except requests.RequestException as error:
            problem = type(error).__name__
            status = None  # no answer at all

        if status == 429:
            if rate_limit_hits == len(RATE_LIMIT_WAITS):
                raise RuntimeError(f"Open-Meteo request failed: {problem} (still blocked after waiting over an hour)")
            wait_seconds = RATE_LIMIT_WAITS[rate_limit_hits]
            rate_limit_hits += 1
        elif status is None or status >= 500:
            if attempt == MAX_ATTEMPTS:
                raise RuntimeError(f"Open-Meteo request failed: {problem} (attempt {attempt} of {MAX_ATTEMPTS})")
            wait_seconds = 2 ** (attempt - 1)
            attempt += 1
        else:
            raise RuntimeError(f"Open-Meteo request failed: {problem}")

        log.warning("    %s. Trying again in %ds", problem, wait_seconds)
        time.sleep(wait_seconds)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 5: Functions to download and save one window
# 
# A window runs from `window_start` up to, **but not including**, `window_end`. Open-Meteo works in whole days and includes the last day, so we ask for one day less.
# 
# **Open-Meteo sends one list per measure, not one record per hour:**
# ```
# "time": ["2026-12-01T00:00", "2026-12-01T01:00"],  "temperature_2m": [13.0, 12.1]
# ```
# `build_records` turns that into one record per city and hour, so Bronze looks the same as for EIA. The values and the measure names are not changed.
# 
# **Bronze table:** one row per city and hour.
# 
# | Column | Example |
# |---|---|
# | `id` | `ERCO_DALLAS\|2026-12-01T00:00` (the key columns joined together; **not unique**, because Bronze keeps every version) |
# | `raw_json` | `{"location_code": "ERCO_DALLAS", "respondent": "ERCO", "time": "2026-12-01T00:00", "temperature_2m": 13.0, ...}` |
# | `ingestion_timestamp` | When it was loaded |
# | `run_id` | Which run loaded it |

# CELL ********************

def build_records(location, answer, expected_hours):
    """Turn the answer for one city into one record per hour."""
    code, name, respondent, latitude, longitude = location

    # Open-Meteo answers for the nearest point on its map, normally well under 0.5 degrees away
    if abs(answer["latitude"] - latitude) > 0.5 or abs(answer["longitude"] - longitude) > 0.5:
        raise RuntimeError(f"The answer for {code} is for {answer['latitude']}, {answer['longitude']}, "
                           f"too far from {latitude}, {longitude}")

    hourly = answer["hourly"]
    for column in ["time"] + MEASURES:
        if len(hourly[column]) != expected_hours:
            raise RuntimeError(f"Expected {expected_hours} hours of {column} for {code}, but got {len(hourly[column])}")

    records = []
    for position, hour in enumerate(hourly["time"]):
        record = {
            "location_code": code,
            "location_name": name,
            "respondent": respondent,
            "latitude": latitude,
            "longitude": longitude,
            "time": hour,
        }
        for measure in MEASURES:
            record[measure] = hourly[measure][position]
        records.append(record)
    return records


def download_window(window_start, window_end):
    """Download one window for all cities."""
    params = {
        "latitude": ",".join(str(location[3]) for location in LOCATIONS),
        "longitude": ",".join(str(location[4]) for location in LOCATIONS),
        "start_date": window_start.strftime("%Y-%m-%d"),
        "end_date": (window_end - timedelta(days=1)).strftime("%Y-%m-%d"),
        "hourly": ",".join(MEASURES),
        "timezone": "GMT",
        "temperature_unit": "celsius",
        "wind_speed_unit": "kmh",
    }
    answers = call_open_meteo(params)
    if len(answers) != len(LOCATIONS):
        raise RuntimeError(f"Expected {len(LOCATIONS)} locations, but got {len(answers)}")

    expected_hours = (window_end - window_start).days * 24
    all_records = []
    for location, answer in zip(LOCATIONS, answers):  # answers come back in the order we asked
        all_records.extend(build_records(location, answer, expected_hours))

    for measure in MEASURES:
        empty = sum(1 for record in all_records if record[measure] is None)
        if empty > 0:
            log.warning("    %s is empty in %d of %d rows", measure, empty, len(all_records))
    return all_records


def build_id(record):
    """Join the key columns into one ID, for example ERCO_DALLAS|2026-12-01T00:00."""
    values = [record.get(column) for column in KEY_COLUMNS]
    if None in values:
        raise ValueError(f"Missing key value. Expected {KEY_COLUMNS} in record: {record}")
    return "|".join(str(value) for value in values)


def save_to_bronze(records):
    """Append the records to the Bronze table."""
    rows = [(build_id(record), json.dumps(record)) for record in records]
    df = (
        spark.createDataFrame(rows, "id string, raw_json string")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("run_id", F.lit(run_id))
        .coalesce(1)  # one file per window instead of many tiny ones
    )
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_lakehouse}.{target_schema}")
    df.write.format("delta").mode("append").saveAsTable(TARGET_TABLE)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 6: Decide which dates to load
# 
# | `load_type` | Starts from |
# |---|---|
# | `incremental` | `cutoff_from` minus `buffer_hours` |
# | `full` | `FULL_LOAD_START` (Step 3), whatever `cutoff_from` is |
# 
# It always loads **everything** up to midnight UTC of the day the run started, so only complete days are loaded.
# 
# **Why 7 days of buffer:** part of the actual weather is first an estimate and is replaced about 5 days later. Loading the last 7 days again picks up the final values.
# 
# **Nothing is downloaded here.** If the dates look wrong, stop and check `cutoff_from` in the config table.

# CELL ********************

def get_run_midnight(run_started):
    """Midnight UTC of the day the run started. Blank (a manual run) means today."""
    if run_started:
        started = datetime.fromisoformat(run_started[:19])  # [:19] drops fractions of a second and the "Z"
    else:
        started = datetime.now(timezone.utc).replace(tzinfo=None)
    return started.replace(hour=0, minute=0, second=0, microsecond=0)


cutoff = datetime.fromisoformat(cutoff_from[:19])

if load_type == "incremental":
    load_start = cutoff - timedelta(hours=buffer_hours)
else:
    load_start = datetime.fromisoformat(FULL_LOAD_START)

load_start = load_start.replace(hour=0, minute=0, second=0, microsecond=0)
load_end = get_run_midnight(run_started)

# Split the dates into windows
windows = []
window_start = load_start
while window_start < load_end:
    window_end = min(window_start + timedelta(days=WINDOW_DAYS), load_end)
    windows.append((window_start, window_end))
    window_start = window_end

log.info("cutoff_from  : %s", cutoff)
log.info("Will load    : %s to %s", load_start, load_end)
log.info("Windows      : %d", len(windows))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 7: Run the load
# 
# For each window: **download → save to Bronze**. It stops at the first failure.

# CELL ********************

total_rows = 0

for number, (window_start, window_end) in enumerate(windows, start=1):
    if number > 1:
        time.sleep(PAUSE_SECONDS)

    log.info("Window %d of %d: %s to %s", number, len(windows), window_start, window_end)
    started = time.time()
    current_step = "download from Open-Meteo"

    try:
        records = download_window(window_start, window_end)

        current_step = f"save to {TARGET_TABLE}"
        save_to_bronze(records)

    except Exception as error:
        log.error("=" * 70)
        log.error("LOAD FAILED")
        log.error("Step   : %s", current_step)
        log.error("Window : %s to %s", window_start, window_end)
        log.error("Reason : %s", error)
        log.error("Saved  : %d window(s) before this one. They will be loaded again on the next run", number - 1)
        log.error("Next   : see the table at the top of this notebook, then re-run")
        log.error("=" * 70)
        raise

    total_rows += len(records)
    log.info("  Saved %d rows in %.0fs", len(records), time.time() - started)

log.info("LOAD FINISHED: %d rows in %d window(s)", total_rows, len(windows))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 8: Check the result
# 
# Rows this run added to Bronze, per day. Every day should have the same count: 20 cities × 24 hours = **480**.

# CELL ********************

display(
    spark.table(TARGET_TABLE)
    .filter(F.col("run_id") == run_id)
    .withColumn("day", F.substring(F.get_json_object("raw_json", "$.time"), 1, 10))
    .groupBy("day").count()
    .orderBy("day")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 9: Return a summary to the pipeline
# 
# The pipeline reads this as `@activity('<notebook activity name>').output.result.exitValue` and logs it in `WH_CONTROL.log.tbl_pipeline_run`, for the end-of-run email.
# 
# ⚠️ This must stay the **last cell**. `exit()` stops the notebook, so nothing after it runs.

# CELL ********************

summary = {
    "target_table": f"{target_schema}.{target_table}",
    "rows": total_rows,
    "window_start": load_start.strftime("%Y-%m-%d %H:%M"),
    "window_end": load_end.strftime("%Y-%m-%d %H:%M"),
}
log.info("Returning to the pipeline: %s", summary)
notebookutils.notebook.exit(json.dumps(summary))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
