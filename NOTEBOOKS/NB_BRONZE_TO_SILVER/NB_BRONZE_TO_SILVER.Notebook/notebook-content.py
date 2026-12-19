# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6bff9caa-2697-41f8-bb46-dddf9bb7ea3a",
# META       "default_lakehouse_name": "LH_SILVER",
# META       "default_lakehouse_workspace_id": "5775af1d-5a1e-47c9-8299-76e40e2b1e0e",
# META       "known_lakehouses": [
# META         {
# META           "id": "6bff9caa-2697-41f8-bb46-dddf9bb7ea3a"
# META         },
# META         {
# META           "id": "6503345d-915f-4d13-b121-87704baa4bff"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Bronze → Silver
# 
# Turns raw JSON in a Bronze table into a clean, typed Silver table, with **one row per primary key** (the latest version).
# 
# | Item | Detail |
# |---|---|
# | **Run by** | Pipelines `PL_BRONZE_TO_SILVER_EIA` and `PL_BRONZE_TO_SILVER_OPENMETEO`, once per Silver table returned by `config.usp_get_silver_config` |
# | **Reads** | Column settings from `WH_CONTROL.config.tbl_silver`, and the Bronze table, for example `lh_bronze.eia.tbl_region` |
# | **Writes** | The Silver table, for example `lh_silver.eia.tbl_region` |
# 
# **How it works**
# 
# | `load_type` | Bronze rows read | Written to Silver |
# |---|---|---|
# | `incremental` | incremental column ≥ `cutoff_from` minus `buffer_hours` (3) **and** < pipeline start time | **MERGE**: new keys inserted, existing keys updated only if the Bronze row is newer |
# | `full` | all rows < pipeline start time | **Overwrite**: Silver is rebuilt from scratch |
# 
# The incremental column is the config row with `is_incremental = 1` (for Bronze sources: `ingestion_timestamp`). Bronze holds several copies of the same key (the daily 7-day buffer reloads them), so only the newest copy of each key is kept.
# 
# **This notebook never changes `cutoff_from`.** The stored procedure `config.usp_update_silver_cutoff` moves it to the pipeline start time, but only when every table in the pipeline succeeded.
# 
# ---
# ## 🚨 It failed. What do I do?
# 
# **1. Read the last red error.** Every check in this notebook stops with a message that says what is wrong.
# 
# **2. Find the message here:**
# 
# | Message contains | Meaning | Fix |
# |---|---|---|
# | `No active column rows` | Config has no columns for this table | Check `config.tbl_silver` for this target table, and `is_active = 1` |
# | `primary key` / `is_incremental` / `datatype` | A config row is wrong | Fix the row in `config.tbl_silver` (see `05_wh_config_seed_silver.sql` for EIA, `09_wh_config_seed_silver_openmeteo.sql` for weather) |
# | `synapsesql` / `Cannot read the config` | Can't reach the config warehouse | Check `CONFIG_WAREHOUSE` in Step 3 and that you can open the warehouse |
# | `not found in any Bronze row` | The JSON key in config doesn't exist in Bronze | Check the spelling of `source_column_name` (it is case-sensitive) |
# | `could not be converted` | Bronze has a value that doesn't fit the Silver type, for example `abc` in a decimal column | Look at the example value. Change `target_datatype`, or fix the source |
# | `empty primary key` | Bronze rows with no value in a key column | Look at the example. Check `is_primary_key` in config |
# | `don't match the config` | Silver table columns differ from config (a column was added or renamed) | Set `load_type = 'full'` for this table, run, then set it back to `'incremental'` |
# | `cutoff_from (...) is not before the run start` | `cutoff_from` in config is in the future, or the run start time is wrong | Check `cutoff_from` in `config.tbl_silver` and the `pipeline_start_time` the master passes |
# | `has no rows, so a full load would empty` | The Bronze table is empty. Nothing was changed | Run the Bronze pipeline first, then re-run |
# | `has no column(s)` ... `no raw_json` | `source_table` in config isn't a Bronze table | Fix `source_table` in `config.tbl_silver` |
# | `load_type must be` / `Table names must start with 'tbl_'` / `buffer_hours cannot be negative` | Bad value in config | Fix the row in `config.tbl_silver` |
# | `duplicate primary keys` | Silver has the same key twice. Should never happen | Set `load_type = 'full'` to rebuild the table |
# 
# **3. Re-run the pipeline. This is always safe.** A failed run doesn't move `cutoff_from`, so the next run reads the same Bronze rows again. MERGE only updates a row when the Bronze copy is newer, so reading a row twice changes nothing.
# 
# **Rebuild a table:** in the `WH_CONTROL` warehouse, then run the pipeline, then set it back:
# ```sql
# UPDATE config.tbl_silver SET load_type = 'full'
# WHERE target_schema = 'eia' AND target_table = 'tbl_region'
# ```


# MARKDOWN ********************

# ## Step 1: Parameters
# 
# The pipeline replaces these values with one row from `config.usp_get_silver_config`. The values below are only used when you run the notebook by hand.
# 
# ⚠️ This must stay marked as the **parameter cell** (cell menu **… → Toggle parameter cell**). Otherwise the pipeline's values are ignored.

# PARAMETERS CELL ********************

source_system = "eia"

source_lakehouse = "lh_bronze"
source_schema = "eia"
source_table = "tbl_region"

target_lakehouse = "lh_silver"
target_schema = "eia"
target_table = "tbl_region"

load_type = "incremental"            # "incremental" = MERGE new Bronze rows, "full" = rebuild Silver
cutoff_from = "1900-01-01T00:00:00"  # incremental only: read Bronze rows loaded at or after this time minus buffer_hours (UTC)
buffer_hours = 3  # incremental only: also re-read Bronze rows loaded this many hours before cutoff_from

run_id = ""       # the pipeline passes the master run ID; blank means a manual run
run_started = ""  # the pipeline passes its start time; blank means now. Bronze rows loaded after this wait for the next run

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 2: Imports and logging
# 
# All log times, and all times in Spark, are in **UTC**.

# CELL ********************

import logging
import sys
import time
import uuid
import json
from datetime import datetime, timedelta, timezone

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

spark.conf.set("spark.sql.session.timeZone", "UTC")  # so times are read and written as UTC

log = logging.getLogger("bronze_to_silver")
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

# CELL ********************

# ----- Locations -----
CONFIG_WAREHOUSE = "WH_CONTROL"
CONFIG_TABLE = f"{CONFIG_WAREHOUSE}.config.tbl_silver"
SOURCE_TABLE = f"{source_lakehouse}.{source_schema}.{source_table}"
TARGET_TABLE = f"{target_lakehouse}.{target_schema}.{target_table}"

# ----- Columns this notebook adds to every Silver table -----
AUDIT_COLUMNS = ["silver_updated_at", "run_id"]

# ----- Types allowed in target_datatype -----
SIMPLE_TYPES = ["string", "int", "bigint", "double", "boolean", "date", "timestamp"]


def parse_utc(text):
    """Turn '2026-12-18T10:15:00.1234567Z' or '2026-12-18' into a datetime (UTC, no time zone attached).
    Keeps at most 6 decimals of a second, the same as the warehouse."""
    text = text.strip().replace("Z", "").replace(" ", "T")
    if "." in text:
        whole, fraction = text.split(".", 1)
        text = f"{whole}.{fraction[:6]}"
    return datetime.fromisoformat(text)


def spark_time(value):
    """A datetime as a Spark timestamp. Written as text so Spark reads it in UTC (set in Step 2)."""
    return F.to_timestamp(F.lit(value.strftime("%Y-%m-%d %H:%M:%S.%f")))


run_id = run_id or f"manual-{uuid.uuid4()}"
window_end = parse_utc(run_started) if run_started else datetime.now(timezone.utc).replace(tzinfo=None)
cutoff = parse_utc(cutoff_from) if load_type == "incremental" else None
window_start = cutoff - timedelta(hours=buffer_hours) if cutoff is not None else None

# ----- Stop now if a parameter is wrong -----
if load_type not in ("full", "incremental"):
    raise ValueError(f"load_type must be 'full' or 'incremental', but it is '{load_type}'")
if not source_table.startswith("tbl_") or not target_table.startswith("tbl_"):
    raise ValueError(f"Table names must start with 'tbl_', but they are '{source_table}' and '{target_table}'")
if buffer_hours < 0:
    raise ValueError(f"buffer_hours cannot be negative, but it is {buffer_hours}. Check config.tbl_silver")
if cutoff is not None and cutoff >= window_end:
    raise ValueError(f"cutoff_from ({cutoff}) is not before the run start ({window_end}). Check cutoff_from in config.tbl_silver")

log.info("Run ID      : %s", run_id)
log.info("Source      : %s", SOURCE_TABLE)
log.info("Target      : %s", TARGET_TABLE)
if load_type == "incremental":
    log.info("Load type   : incremental, Bronze rows loaded from %s to %s", window_start, window_end)
else:
    log.info("Load type   : full, all Bronze rows loaded before %s", window_end)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 4: Read the column settings
# 
# One row per Silver column from `config.tbl_silver`, active rows only, in `config_id` order (which is also the column order in Silver).

# CELL ********************

import com.microsoft.spark.fabric  # adds spark.read.synapsesql, for reading the warehouse

try:
    config_rows = (
        spark.read.synapsesql(CONFIG_TABLE)
        .filter(
            (F.col("source_system") == source_system)
            & (F.col("target_lakehouse") == target_lakehouse)
            & (F.col("target_schema") == target_schema)
            & (F.col("target_table") == target_table)
            & (F.col("is_active").cast("int") == 1)
        )
        .orderBy("config_id")
        .collect()
    )
except Exception as error:
    raise RuntimeError(f"Cannot read the config from {CONFIG_TABLE}. Check CONFIG_WAREHOUSE in Step 3") from error

# Each column as a small dictionary, easier to read below
COLUMNS = [
    {
        "source": row.source_column_name,
        "target": row.target_column_name,
        "datatype": row.target_datatype.strip().lower(),
        "is_key": bool(row.is_primary_key),
        "is_incremental": bool(row.is_incremental),
    }
    for row in config_rows
]

# ----- Check the settings -----
if not COLUMNS:
    raise ValueError(f"No active column rows in {CONFIG_TABLE} for {TARGET_TABLE}")

KEY_COLUMNS = [c["target"] for c in COLUMNS if c["is_key"]]
INCREMENTAL_COLUMNS = [c["target"] for c in COLUMNS if c["is_incremental"]]

if not KEY_COLUMNS:
    raise ValueError(f"{TARGET_TABLE} has no primary key column. Set is_primary_key = 1 on its key columns")
if len(INCREMENTAL_COLUMNS) != 1:
    raise ValueError(f"{TARGET_TABLE} needs exactly one is_incremental column, but has {INCREMENTAL_COLUMNS or 'none'}")

INCREMENTAL_COLUMN = INCREMENTAL_COLUMNS[0]

for c in COLUMNS:
    is_decimal = c["datatype"].startswith("decimal(") and c["datatype"].endswith(")")
    if c["datatype"] not in SIMPLE_TYPES and not is_decimal:
        raise ValueError(f"Unknown target_datatype '{c['datatype']}' for column {c['target']}")
    if c["target"] in AUDIT_COLUMNS:
        raise ValueError(f"Column name {c['target']} is added by this notebook. Use another name in config")

log.info("Columns     : %d (key: %s, incremental: %s)", len(COLUMNS), ", ".join(KEY_COLUMNS), INCREMENTAL_COLUMN)
for c in COLUMNS:
    log.info("    %-22s -> %-22s %s", c["source"], c["target"], c["datatype"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 5: Read Bronze and convert the columns
# 
# Each `source_column_name` is either a **Bronze table column** (such as `ingestion_timestamp`) or a **key inside `raw_json`** (such as `respondent-name`). Bronze table columns are checked first.
# 
# Every value is read as text first, then converted to its Silver type. Both are kept for now, so Step 6 can find values that didn't convert.

# CELL ********************

bronze = spark.table(SOURCE_TABLE)

# Which sources are Bronze columns, and which are keys inside raw_json
JSON_KEYS = [c["source"] for c in COLUMNS if c["source"] not in bronze.columns]
if JSON_KEYS and "raw_json" not in bronze.columns:
    raise ValueError(f"{SOURCE_TABLE} has no column(s) {JSON_KEYS} and no raw_json to read them from")

# Parse raw_json once, reading every key as text
json_schema = StructType([StructField(key, StringType()) for key in JSON_KEYS])
if JSON_KEYS:
    bronze = bronze.withColumn("_json", F.from_json("raw_json", json_schema))


def source_value(source):
    """The value as it is in Bronze: a Bronze column, or a key inside raw_json."""
    if source in JSON_KEYS:
        return F.col("_json").getField(source)
    return F.col(f"`{source}`")


# For each column: _raw_<name> = text as in Bronze, <name> = converted to the Silver type
selected = []
for c in COLUMNS:
    selected.append(source_value(c["source"]).cast("string").alias(f"_raw_{c['target']}"))
    selected.append(source_value(c["source"]).cast(c["datatype"]).alias(c["target"]))

rows = bronze.select(*selected)

# ----- Keep only the Bronze rows for this run -----
rows = rows.filter(F.col(INCREMENTAL_COLUMN) < spark_time(window_end))
if load_type == "incremental":
    rows = rows.filter(F.col(INCREMENTAL_COLUMN) >= spark_time(window_start))

rows = rows.cache()  # used by several steps below, so read Bronze only once
rows_read = rows.count()
log.info("Bronze rows read: %d", rows_read)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 6: Data checks
# 
# Stops the run if:
# - a JSON key from config is in **no** row (usually a spelling mistake in config),
# - a key column is empty,
# - a value is in Bronze but couldn't be converted (for example `abc` in a decimal column; Spark would silently make it empty).

# CELL ********************

if rows_read > 0:
    # One pass over the data: for every column, count rows with a value, and rows that didn't convert
    checks = []
    for c in COLUMNS:
        raw = F.col(f"_raw_{c['target']}")
        has_value = raw.isNotNull() & (F.trim(raw) != "")
        checks.append(F.sum(F.when(has_value, 1).otherwise(0)).alias(f"filled_{c['target']}"))
        checks.append(F.sum(F.when(has_value & F.col(c["target"]).isNull(), 1).otherwise(0)).alias(f"bad_{c['target']}"))
    counts = rows.agg(*checks).first().asDict()

    problems = []
    for c in COLUMNS:
        name = c["target"]
        if counts[f"filled_{name}"] == 0:
            problems.append(f"'{c['source']}' was not found in any Bronze row (column {name}). Check source_column_name in config")
        elif counts[f"bad_{name}"] > 0:
            example = rows.filter(F.col(f"_raw_{name}").isNotNull() & F.col(name).isNull()).first()[f"_raw_{name}"]
            problems.append(f"{counts[f'bad_{name}']} value(s) in {name} could not be converted to {c['datatype']}, for example '{example}'")

    empty_key = F.lit(False)
    for key in KEY_COLUMNS:
        empty_key = empty_key | F.col(key).isNull()
    empty_key_rows = rows.filter(empty_key).count()
    if empty_key_rows > 0:
        example = rows.filter(empty_key).select(*KEY_COLUMNS).first().asDict()
        problems.append(f"{empty_key_rows} row(s) have an empty primary key, for example {example}")

    if problems:
        for problem in problems:
            log.error(problem)
        raise ValueError(f"Data checks failed for {TARGET_TABLE}: " + " | ".join(problems))

    log.info("Data checks passed")
else:
    log.info("No new Bronze rows, so there is nothing to check")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 7: Keep the newest copy of each key
# 
# Bronze can hold the same key many times (the daily buffer loads the last 7 days again). For each key, keep the row with the newest incremental value. MERGE would fail if two rows had the same key.

# CELL ********************

newest_first = Window.partitionBy(*KEY_COLUMNS).orderBy(F.col(INCREMENTAL_COLUMN).desc())

TARGET_COLUMNS = [c["target"] for c in COLUMNS]

latest = (
    rows.withColumn("_copy_number", F.row_number().over(newest_first))
    .filter(F.col("_copy_number") == 1)
    .select(*TARGET_COLUMNS)  # drops the _raw_ columns
    .withColumn("silver_updated_at", F.current_timestamp())
    .withColumn("run_id", F.lit(run_id))
)

rows_to_write = latest.count()
log.info("Rows after keeping the newest copy of each key: %d (%d older copies dropped)", rows_to_write, rows_read - rows_to_write)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 8: Write to Silver
# 
# - **full**: replace the whole table.
# - **incremental, table doesn't exist yet**: create it.
# - **incremental**: MERGE on the primary key. An existing row is only updated when the Bronze copy is **newer**, so re-reading old Bronze rows changes nothing.

# CELL ********************

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_lakehouse}.{target_schema}")

try:
    spark.table(TARGET_TABLE).limit(0)
    target_exists = True
except Exception:
    target_exists = False

rows_inserted = 0
rows_updated = 0

if rows_to_write == 0 and load_type == "full":
    raise ValueError(f"{SOURCE_TABLE} has no rows, so a full load would empty {TARGET_TABLE}. Nothing was changed")

elif rows_to_write == 0:
    log.info("Nothing new to write")

elif load_type == "full" or not target_exists:
    log.info("%s %s", "Rebuilding" if target_exists else "Creating", TARGET_TABLE)
    (
        latest.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")  # lets a full load change the columns
        .saveAsTable(TARGET_TABLE)
    )
    rows_inserted = rows_to_write

else:
    # The Silver table must have exactly the columns the config describes
    expected = {name: dtype for name, dtype in latest.dtypes}
    actual = {name: dtype for name, dtype in spark.table(TARGET_TABLE).dtypes}
    if expected != actual:
        raise ValueError(
            f"The columns of {TARGET_TABLE} don't match the config. "
            f"Only in Silver: {sorted(set(actual.items()) - set(expected.items()))}. "
            f"Only in config: {sorted(set(expected.items()) - set(actual.items()))}. "
            f"Set load_type = 'full' for this table to rebuild it"
        )

    latest.createOrReplaceTempView("silver_new_rows")
    match_on = " AND ".join(f"target.`{key}` = source.`{key}`" for key in KEY_COLUMNS)

    merge_sql = f"""
        MERGE INTO {TARGET_TABLE} AS target
        USING silver_new_rows AS source
        ON {match_on}
        WHEN MATCHED AND source.`{INCREMENTAL_COLUMN}` > target.`{INCREMENTAL_COLUMN}` THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """
    log.info("Merging into %s on %s", TARGET_TABLE, ", ".join(KEY_COLUMNS))
    result = spark.sql(merge_sql).first()
    rows_inserted = result["num_inserted_rows"]
    rows_updated = result["num_updated_rows"]

rows.unpersist()
log.info("Inserted: %d, updated: %d", rows_inserted, rows_updated)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 9: Checks after writing
# 
# Silver must have exactly one row per primary key.

# CELL ********************

if rows_to_write > 0:
    silver = spark.table(TARGET_TABLE)
    silver_rows = silver.count()
    duplicate_keys = silver.groupBy(*KEY_COLUMNS).count().filter(F.col("count") > 1).count()

    if duplicate_keys > 0:
        raise ValueError(f"{TARGET_TABLE} has {duplicate_keys} duplicate primary keys. Set load_type = 'full' to rebuild it")

    log.info("%s now has %d rows, one per key", TARGET_TABLE, silver_rows)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 10: Send the result to the pipeline
# 
# The pipeline reads this as `exitValue` and writes it to `log.tbl_pipeline_run`. `rows` is the number of Silver rows inserted or updated; the window is when the Bronze rows read were loaded.

# CELL ********************

summary = {
    "target_table": f"{target_schema}.{target_table}",
    "rows": rows_inserted + rows_updated,
    "rows_read": rows_read,
    "rows_inserted": rows_inserted,
    "rows_updated": rows_updated,
    "load_type": load_type,
    "window_start": window_start.strftime("%Y-%m-%d %H:%M") if window_start else "beginning",
    "window_end": window_end.strftime("%Y-%m-%d %H:%M"),
}
log.info("Returning to the pipeline: %s", summary)
notebookutils.notebook.exit(json.dumps(summary))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
