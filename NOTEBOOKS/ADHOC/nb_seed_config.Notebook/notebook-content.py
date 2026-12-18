# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "8f1d34a0-5935-4a5d-8178-67119d78ad02",
# META       "default_lakehouse_name": "lh_config",
# META       "default_lakehouse_workspace_id": "5775af1d-5a1e-47c9-8299-76e40e2b1e0e",
# META       "known_lakehouses": [
# META         {
# META           "id": "8f1d34a0-5935-4a5d-8178-67119d78ad02"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Bronze config
# 
# Creates or updates the config table, with one row per source. **Safe to re-run at any time.**
# 
# | | |
# |---|---|
# | **Run by** | You, whenever you add or change a source |
# | **Writes** | `lh_config.config.tbl_bronze` |
# 
# ⚠️ **`cutoff_from` is only used when a source is added for the first time.** After that, `nb_update_cutoff` moves it every day and this notebook leaves it alone.
# 
# To reload history, move it back by hand and run the pipeline:
# ```sql
# UPDATE lh_config.config.tbl_bronze SET cutoff_from = '2022-01-01' WHERE config_id = 1
# ```

# MARKDOWN ********************

# ## Step 1: Define the sources
# 
# **This is the only cell you normally edit.** To switch a source off, set `is_active` to `False`. Deleting its line here does not remove it from the table.
# 
# | Column | Meaning |
# |---|---|
# | `primary_key_columns` | Columns that identify one record, separated by commas |
# | `load_type` | `incremental` = from `cutoff_from` minus the buffer. `full` = from `cutoff_from` on every run, for small sources that are reloaded completely |
# | `cutoff_from` | First date to load (UTC) |
# | `buffer_hours` | How far back to re-load, to pick up corrections. 168 = 7 days |

# CELL ********************

from datetime import datetime

CONFIG_SCHEMA = """
    config_id int, source_system string, source_api string, source_columns string,
    primary_key_columns string,
    target_lakehouse string, target_schema string, target_table string,
    load_type string, cutoff_from timestamp, buffer_hours int, is_active boolean
"""

config_rows = [
    (1, "eia", "electricity/rto/region-data", None,
     "respondent,period,type",
     "lh_bronze", "eia", "region_data",
     "incremental", datetime(2022, 1, 1), 168, True),
    (2, "eia", "electricity/rto/fuel-type-data", None,
     "respondent,period,fueltype",
     "lh_bronze", "eia", "fuel_type_data",
     "incremental", datetime(2022, 1, 1), 168, False),
]

config = spark.createDataFrame(config_rows, CONFIG_SCHEMA)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 2: Check the values
# 
# Catches mistakes here, not halfway through a pipeline run.

# CELL ********************

assert config.filter("load_type NOT IN ('full', 'incremental')").isEmpty(), "load_type must be 'full' or 'incremental'"
assert config.filter("primary_key_columns IS NULL").isEmpty(), "primary_key_columns is missing"
assert config.filter("cutoff_from IS NULL").isEmpty(), "cutoff_from is missing"
assert config.filter("buffer_hours IS NULL OR buffer_hours < 0").isEmpty(), "buffer_hours is missing or negative"
assert config.count() == config.select("config_id").distinct().count(), "Two rows have the same config_id"
assert config.count() == config.select("target_lakehouse", "target_schema", "target_table").distinct().count(), "Two rows share a target table"
print("All checks passed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 3: Save the config
# 
# New sources are added. Existing ones get every change **except `cutoff_from`**.

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS lh_config.config")
spark.sql(f"CREATE TABLE IF NOT EXISTS lh_config.config.tbl_bronze ({CONFIG_SCHEMA}) USING DELTA")

config.createOrReplaceTempView("new_config")

columns_to_update = [column for column in config.columns if column not in ("config_id", "cutoff_from")]
update_list = ", ".join(f"target.{column} = source.{column}" for column in columns_to_update)

spark.sql(f"""
    MERGE INTO lh_config.config.tbl_bronze AS target
    USING new_config AS source
    ON target.config_id = source.config_id
    WHEN MATCHED THEN UPDATE SET {update_list}
    WHEN NOT MATCHED THEN INSERT *
""")

display(spark.table("lh_config.config.tbl_bronze").orderBy("config_id"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
