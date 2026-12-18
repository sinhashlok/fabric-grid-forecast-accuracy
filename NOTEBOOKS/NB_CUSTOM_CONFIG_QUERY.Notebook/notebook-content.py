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

# PARAMETERS CELL ********************

custom_query = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql(custom_query)
notebookutils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
