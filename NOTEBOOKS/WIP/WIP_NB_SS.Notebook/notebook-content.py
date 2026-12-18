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
# META         },
# META         {
# META           "id": "a76360a4-0714-4ecb-b224-ecf7c98f3341"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT *
# MAGIC FROM lh_config.config.tbl_bronze
# MAGIC WHERE source_system = 'eia'
# MAGIC     AND is_active = 1;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT * FROM lh_config.log.tbl_bronze

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
