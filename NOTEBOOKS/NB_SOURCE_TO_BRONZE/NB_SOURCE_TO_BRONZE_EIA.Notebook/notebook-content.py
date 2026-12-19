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

# # EIA → Bronze
# 
# Downloads hourly US electricity data from the EIA API and **appends** it to a Bronze table as raw JSON.
# 
# | Item | Detail |
# |---|---|
# | **Run by** | Pipeline `PL_SOURCE_TO_BRONZE_EIA`, once per active row in `WH_CONTROL.config.tbl_bronze` |
# | **Reads** | EIA API, and the API key file `Files/secrets/eia_key.txt` in `LH_BRONZE` |
# | **Writes** | The Bronze table, for example `lh_bronze.eia.tbl_region` |
# 
# **How it works:** it loads from a start date up to **midnight UTC of the day the pipeline started** (that midnight is not included), in windows of **up to 31 days**.
# - `incremental`: the start is `cutoff_from` minus `buffer_hours`, rounded down to midnight.
# - `full`: the start is always `FULL_LOAD_START` (2022-01-01), whatever `cutoff_from` is.
# 
# **This notebook never changes `cutoff_from`.** The stored procedure `config.usp_update_bronze_cutoff` moves it forward, but only when every table in the pipeline succeeded.
# 
# ---
# ## 🚨 It failed. What do I do?
# 
# **1. Read the red `ERROR` lines under Step 8.** They say which step failed, for which dates, and what to check. If Step 8 never ran, the error is under the last step that did run.
# 
# **2. Find the message here:**
# 
# | Message contains | Meaning | Fix |
# |---|---|---|
# | `HTTP 403` | API key is wrong or inactive | Replace the key in `LH_BRONZE/Files/secrets/eia_key.txt` |
# | `HTTP 429` | Too many requests | Wait an hour, then re-run |
# | `HTTP 500`, `502`, `503`, `504` | EIA is having problems | Wait, then re-run. Nothing to fix on our side |
# | `HTTP 400` or `404` | EIA rejected the request | Check `source_api` and `primary_key_columns` in the config table |
# | `ConnectTimeout`, `ReadTimeout`, `ConnectionError` | Could not reach EIA | Re-run. If it repeats, check whether eia.gov opens in a browser |
# | `returned no rows` | EIA has no data for that region and window | Check the region on eia.gov. If it is an outage, re-run later |
# | `Missing key value` | EIA sent a record without one of the key columns | Check `primary_key_columns` against the record in the message |
# | `Cannot read the API key` | Setup problem | Check that the key file exists in `LH_BRONZE` |
# | `This notebook only loads 'eia'` | The config row has the wrong `source_system` | Fix `source_system` in `config.tbl_bronze` |
# | `Unknown source_api` | The endpoint isn't in `EIA_FILTERS` | Fix `source_api` in the config row, or add the endpoint in Step 3 |
# | `load_type must be` | Typo in config | Set it to `full` or `incremental` |
# | `buffer_hours cannot be negative` | Bad config value | Use 0 or more |
# | `Table names must start with 'tbl_'` | Bad `target_table` in config | Fix it in `config.tbl_bronze` |
# | Warning `Table ... doesn't exist yet` | Normal on the first load. Otherwise the config name and the lakehouse table name differ | Check `target_table` against the lakehouse |
# 
# **3. Re-run the pipeline. This is always safe.** A failed run does not move `cutoff_from`, so the next run loads the same dates again. Windows that were already saved get loaded twice, which is expected: Silver keeps only the latest copy of each `id`.
# 
# **After a `full` load:** `full` never moves `cutoff_from` and does not switch itself off. Set `load_type` back to `incremental` after one good run, or every run reloads all history into Bronze.
# 
# **Reload older dates:** move `cutoff_from` back in the `WH_CONTROL` warehouse, then run the pipeline:
# ```sql
# UPDATE config.tbl_bronze SET cutoff_from = '2026-11-01' WHERE config_id = 1
# ```


# MARKDOWN ********************

# ## Step 1: Parameters
# 
# The pipeline replaces these values. The ones below are only used when you run the notebook by hand.
# 
# ⚠️ This must stay marked as the **parameter cell** (cell menu **… → Toggle parameter cell**). Otherwise the pipeline's values are ignored.

# PARAMETERS CELL ********************

config_id = 1
source_system = "eia"
source_api = "electricity/rto/region-data"
primary_key_columns = "respondent,period,type"

target_lakehouse = "lh_bronze"
target_schema = "eia"
target_table = "tbl_region"         # every Bronze table is named tbl_<name>

load_type = "incremental"            # "incremental" = from cutoff_from minus the buffer, "full" = from FULL_LOAD_START (Step 3)
cutoff_from = "2022-01-01T00:00:00"  # loaded up to here so far (UTC)
buffer_hours = 168                   # incremental only: how far back to re-load, to pick up EIA's corrections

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

log = logging.getLogger("eia_to_bronze")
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
# **To add or remove a region, or add an EIA endpoint, change it here.**

# CELL ********************

# ----- EIA settings -----
EIA_BASE_URL = "https://api.eia.gov/v2"
EIA_PAGE_SIZE = 5000  # the most rows EIA returns in one request
EIA_REGIONS = ["CISO", "ERCO", "ISNE", "MISO", "NYIS", "PJM", "SWPP"]
EIA_FILTERS = {       # extra filters for each endpoint
    "electricity/rto/region-data": {"type": ["D", "DF", "NG", "TI"]},  # demand, forecast, generation, interchange
    "electricity/rto/fuel-type-data": {},
}

# ----- Load settings -----
WINDOW_DAYS = 31  # download and save this many days at a time, to keep memory use small
MAX_ATTEMPTS = 5  # tries per API request
FULL_LOAD_START = "2022-01-01"  # load_type "full" always starts here (UTC), whatever cutoff_from is

# ----- Locations -----
CONFIG_LAKEHOUSE = "LH_BRONZE"
KEY_FILE = "Files/secrets/eia_key.txt"
TARGET_TABLE = f"{target_lakehouse}.{target_schema}.{target_table}"

KEY_COLUMNS = [column.strip() for column in primary_key_columns.split(",")]
run_id = run_id or f"manual-{uuid.uuid4()}"

# ----- Stop now if a parameter is wrong -----
if source_system != "eia":
    raise ValueError(f"This notebook only loads 'eia', but source_system is '{source_system}'")
if source_api not in EIA_FILTERS:
    raise ValueError(f"Unknown source_api '{source_api}'. Add it to EIA_FILTERS in Step 3")
if load_type not in ("full", "incremental"):
    raise ValueError(f"load_type must be 'full' or 'incremental', but it is '{load_type}'")
if buffer_hours < 0:
    raise ValueError(f"buffer_hours cannot be negative, but it is {buffer_hours}")
if not target_table.startswith("tbl_"):
    raise ValueError(f"Table names must start with 'tbl_', but target_table is '{target_table}'. Fix it in config.tbl_bronze")

log.info("Run ID      : %s", run_id)
log.info("Config ID   : %s", config_id)
log.info("Source      : %s", source_api)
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

# ## Step 4: Read the API key
# 
# Read from `LH_BRONZE` by name, so it doesn't matter which lakehouse is attached to this notebook. The key itself is **never** printed.

# CELL ********************

try:
    lakehouse = notebookutils.lakehouse.get(CONFIG_LAKEHOUSE)
    key_path = f"abfss://{lakehouse.workspaceId}@onelake.dfs.fabric.microsoft.com/{lakehouse.id}/{KEY_FILE}"
    api_key = notebookutils.fs.head(key_path, 200).strip()
except Exception as error:
    raise RuntimeError(f"Cannot read the API key from {CONFIG_LAKEHOUSE}/{KEY_FILE}") from error

if not api_key:
    raise RuntimeError(f"Cannot read the API key: {CONFIG_LAKEHOUSE}/{KEY_FILE} is empty")

log.info("API key loaded (%d characters)", len(api_key))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 5: Function to call the EIA API
# 
# Sends **one request**. Temporary problems (timeouts, rate limits, EIA server errors) are tried again after 1, 2, 4 and 8 seconds. Permanent ones, such as a bad key, fail straight away.

# CELL ********************

def call_eia(params):
    """Send one request to EIA and return the 'response' part of the JSON."""
    url = f"{EIA_BASE_URL}/{source_api}/data/"
    region = params["facets[respondent][]"]

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = requests.get(url, params=params, timeout=(10, 60))  # seconds to connect, to read
            if response.status_code == 200:
                return response.json()["response"]
            problem = f"HTTP {response.status_code}"
            can_retry = response.status_code == 429 or response.status_code >= 500
        except requests.RequestException as error:
            problem = type(error).__name__  # name only: the full message can contain the API key
            can_retry = True

        if not can_retry or attempt == MAX_ATTEMPTS:
            raise RuntimeError(f"EIA request failed for region {region}: {problem} (attempt {attempt} of {MAX_ATTEMPTS})")

        wait_seconds = 2 ** (attempt - 1)
        log.warning("    %s: %s on attempt %d of %d, trying again in %ds",
                    region, problem, attempt, MAX_ATTEMPTS, wait_seconds)
        time.sleep(wait_seconds)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 6: Functions to download and save one window
# 
# A window runs from `window_start` up to, **but not including**, `window_end`. EIA includes the end hour, so we ask for one hour less.
# 
# **Bronze table:** one row per EIA record.
# 
# | Column | Example |
# |---|---|
# | `id` | `ERCO\|2026-12-01T00\|D` (the key columns joined together; **not unique**, because Bronze keeps every version) |
# | `raw_json` | The record exactly as EIA sent it |
# | `ingestion_timestamp` | When it was loaded |
# | `run_id` | Which run loaded it |

# CELL ********************

def download_region(region, window_start, window_end):
    """Download every page for one region."""
    params = {
        "api_key": api_key,
        "frequency": "hourly",
        "data[0]": "value",
        "facets[respondent][]": region,
        "start": window_start.strftime("%Y-%m-%dT%H"),
        "end": (window_end - timedelta(hours=1)).strftime("%Y-%m-%dT%H"),
        "length": EIA_PAGE_SIZE,
    }
    for name, values in EIA_FILTERS[source_api].items():
        params[f"facets[{name}][]"] = values

    # A fixed sort order, so no row is skipped or repeated between pages
    for position, column in enumerate(KEY_COLUMNS):
        params[f"sort[{position}][column]"] = column
        params[f"sort[{position}][direction]"] = "asc"

    records = []
    offset = 0
    while True:
        params["offset"] = offset
        page = call_eia(params)
        records.extend(page["data"])
        offset += EIA_PAGE_SIZE
        if offset >= int(page["total"]):
            return records


def download_window(window_start, window_end):
    """Download one window for all regions."""
    all_records = []
    for region in EIA_REGIONS:
        records = download_region(region, window_start, window_end)
        if not records:
            raise RuntimeError(f"EIA returned no rows for region {region}")
        log.info("    %s: %d rows", region, len(records))
        all_records.extend(records)
    return all_records


def build_id(record):
    """Join the key columns into one ID, for example ERCO|2026-12-01T00|D."""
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

# ## Step 7: Decide which dates to load
# 
# | `load_type` | Starts from |
# |---|---|
# | `incremental` | `cutoff_from` minus `buffer_hours` |
# | `full` | `FULL_LOAD_START` (2022-01-01), ignoring `cutoff_from` |
# 
# It always loads **everything** up to midnight UTC of the day the run started, so only complete days are loaded.
# 
# **Example:** if nothing ran for 20 days, `cutoff_from` is still 20 days old. With a 7-day buffer, this run loads the last 27 days, so there is no gap.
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

# ## Step 8: Run the load
# 
# For each window: **download → save to Bronze**. It stops at the first failure.

# CELL ********************

total_rows = 0

for number, (window_start, window_end) in enumerate(windows, start=1):
    log.info("Window %d of %d: %s to %s", number, len(windows), window_start, window_end)
    started = time.time()
    current_step = "download from EIA"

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

# ## Step 9: Check the result
# 
# Rows this run added to Bronze, per day. For `region-data` a complete day is 7 regions × 24 hours × 4 types = 672. A day with fewer rows is usually EIA publishing late (the 7-day buffer reloads it on the next run). `fuel-type-data` has no fixed count, because the number of fuel types varies by region.

# CELL ********************

display(
    spark.table(TARGET_TABLE)
    .filter(F.col("run_id") == run_id)
    .withColumn("day", F.substring(F.get_json_object("raw_json", "$.period"), 1, 10))
    .groupBy("day").count()
    .orderBy("day")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 10: Return a summary to the pipeline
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
