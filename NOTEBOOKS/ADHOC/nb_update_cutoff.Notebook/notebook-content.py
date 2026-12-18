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

# # Update `cutoff_from`
# 
# Moves `cutoff_from` forward for every active `incremental` source, to midnight UTC of the day the pipeline started.
# 
# | | |
# |---|---|
# | **Run by** | Pipeline `pl_source_to_bronze`, once, **only if every source loaded successfully** |
# | **Updates** | `cutoff_from` in `lh_config.config.tbl_bronze` |
# 
# **Why a separate notebook?** Sources load in parallel. If each one updated the config table itself, they would clash with a `ConcurrentAppendException`. Here there is only one writer.
# 
# **Rules**
# - Only active, `incremental` sources move. `full` sources reload from the same date every time.
# - `cutoff_from` never moves backwards.
# - If any source failed, this notebook does not run and nothing moves. The next run loads the same dates again, plus the new day.
# 
# ---
# ## 🚨 It failed. What do I do?
# 
# **Nothing is lost.** The next pipeline run loads the same dates again, and Silver removes the duplicates. Fix the error and wait for the next run.

# MARKDOWN ********************

# ## Step 1: Parameters
# 
# The pipeline passes its start time. Blank means today, for a manual run.
# 
# This must stay marked as the **parameter cell**.

# PARAMETERS CELL ********************

run_started = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 2: Imports and logging

# CELL ********************

import logging
import sys
import time
from datetime import datetime, timezone

log = logging.getLogger("update_cutoff")
log.setLevel(logging.INFO)
log.propagate = False
log.handlers.clear()  # stops duplicate lines when this cell is run twice

formatter = logging.Formatter("%(asctime)s UTC | %(levelname)-7s | %(message)s", "%Y-%m-%d %H:%M:%S")
formatter.converter = time.gmtime

handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(formatter)
log.addHandler(handler)

CONFIG_TABLE = "lh_config.config.tbl_bronze"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 3: Work out the new `cutoff_from`
# 
# The same calculation the load notebook uses for its end date, so the two always match.

# CELL ********************

def get_run_midnight(run_started):
    """Midnight UTC of the day the run started. Blank (a manual run) means today."""
    if run_started:
        started = datetime.fromisoformat(run_started[:19])  # [:19] drops fractions of a second and the "Z"
    else:
        started = datetime.now(timezone.utc).replace(tzinfo=None)
    return started.replace(hour=0, minute=0, second=0, microsecond=0)


new_cutoff = get_run_midnight(run_started)
log.info("New cutoff_from: %s", new_cutoff)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 4: Move `cutoff_from` forward

# CELL ********************

spark.sql(f"""
    UPDATE {CONFIG_TABLE}
    SET cutoff_from = TIMESTAMP '{new_cutoff}'
    WHERE is_active = true
      AND load_type = 'incremental'
      AND cutoff_from < TIMESTAMP '{new_cutoff}'
""")
log.info("cutoff_from updated")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 5: Check the result

# CELL ********************

display(spark.sql(f"""
    SELECT config_id, source_api, load_type, cutoff_from, buffer_hours, is_active
    FROM {CONFIG_TABLE}
    ORDER BY config_id
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
