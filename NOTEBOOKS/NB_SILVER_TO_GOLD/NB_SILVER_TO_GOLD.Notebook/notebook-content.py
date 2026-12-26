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
# META           "id": "3756f83c-dae4-4f25-be5c-63aa91dfd4ef"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Silver → Gold
# 
# Builds the business tables: how accurate were the grid operators' day-ahead demand forecasts, and was a miss caused by the weather forecast?
# 
# | Item | Detail |
# |---|---|
# | **Run by** | Pipeline `PL_SILVER_TO_GOLD`, once a day, after EIA **and** weather are in Silver |
# | **Reads** | `lh_silver.eia.tbl_region`, `lh_silver.eia.tbl_fuel_type`, `lh_silver.openmeteo.tbl_weather_actual`, `lh_silver.openmeteo.tbl_weather_forecast` |
# | **Writes** | 8 tables in `lh_gold.grid` |
# 
# | Table | One row is |
# |---|---|
# | `tbl_dim_region` | a grid operator |
# | `tbl_dim_date` | a calendar day |
# | `tbl_dim_hour` | an hour of the day, 1 to 24 |
# | `tbl_dim_fuel` | a fuel type |
# | `tbl_dim_location` | a weather city |
# | `tbl_fact_demand_hourly` | a region and UTC hour |
# | `tbl_fact_peak_daily` | a region and local day |
# | `tbl_fact_generation_hourly` | a region, UTC hour and fuel |
# 
# **How it works:** every table is rebuilt from scratch on every run. There is no cutoff and no config row. Corrections EIA makes to old hours are picked up automatically.
# 
# **Sign of an error:** `error = forecast - actual`. Positive means the forecast was too high.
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
# | `Cannot read` | A Silver table is missing, or the notebook can't see `LH_SILVER` | Add `LH_SILVER` to the notebook (Explorer, **Add data items**). Check that the Silver pipelines have run |
# | `lh_gold` and `not found` (Step 4) | The Gold lakehouse doesn't exist, or the notebook can't see it | Create lakehouse `LH_GOLD` with **schemas on**. If it exists, add it to the notebook (Explorer, **Add data items**) |
# | `has no rows` | A Silver table is empty. Gold was not changed | Run the Silver pipeline of that source, then re-run |
# | `Regions in Silver` | EIA data has a new or missing operator. Gold was not changed | Add or remove the region in `EXPECTED_REGIONS` (Step 2) and in `tbl_dim_region` (Step 5) |
# | `types in Silver` | D, DF, NG or TI is missing completely. Gold was not changed | Check `EIA_FILTERS` in `NB_SOURCE_TO_BRONZE_EIA` |
# | `Dimension checks failed` ... `population` | A weather city was added without a population | Add its population in Step 5, `tbl_dim_location` |
# | `Fact checks failed` | A fact table was built, but is wrong. The message names the table and the problem | Don't use Gold until it is fixed. To go back to the last good version, see below |
# | Warning `Unmapped` | EIA sent a fuel code we don't know. Not a failure | Add the code to the mapping in Step 5, `tbl_dim_fuel` |
# | Warning `suspicious` (Step 12) | EIA published an impossible value. Not a failure: the hour is flagged and left out of accuracy | Nothing to fix. If a real value is flagged, raise the limit in Steps 8 and 10 |
# | Warning `Weather ends` | Weather is more than a day behind demand. Not a failure | Check the weather pipeline. The missing hours have empty weather columns |
# 
# **3. Re-run. This is always safe.** Every table is replaced as a whole, so running twice gives the same result as running once.
# 
# **Go back to an older version** of a table (find the number with the first command):
# ```sql
# DESCRIBE HISTORY lh_gold.grid.tbl_fact_demand_hourly
# RESTORE TABLE lh_gold.grid.tbl_fact_demand_hourly TO VERSION AS OF 12
# ```


# MARKDOWN ********************

# ## Step 1: Parameters
# 
# The pipeline replaces these values. The ones below are only used when you run the notebook by hand.
# 
# ⚠️ This must stay marked as the **parameter cell** (cell menu **… → Toggle parameter cell**). Otherwise the pipeline's values are ignored.

# PARAMETERS CELL ********************

run_id = ""       # the pipeline passes the master run ID; blank means a manual run
run_started = ""  # the pipeline passes its start time; blank means now. Only used in the log

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 2: Logging and settings
# 
# All log times, and all times in Spark, are in **UTC**. The time rules in Step 7 only work with this setting, so always run this cell first.

# CELL ********************

import json
import logging
import sys
import time
import uuid
from datetime import datetime, timezone

spark.conf.set("spark.sql.session.timeZone", "UTC")            # so times are read and written as UTC
spark.conf.set("spark.sql.parquet.vorder.default", "true")    # V-Order: a file layout that Power BI reads faster

log = logging.getLogger("silver_to_gold")
log.setLevel(logging.INFO)
log.propagate = False
log.handlers.clear()  # stops duplicate lines when this cell is run twice

formatter = logging.Formatter("%(asctime)s UTC | %(levelname)-7s | %(message)s", "%Y-%m-%d %H:%M:%S")
formatter.converter = time.gmtime

handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(formatter)
log.addHandler(handler)

# ----- Settings -----
EXPECTED_REGIONS = ["CISO", "ERCO", "ISNE", "MISO", "NYIS", "PJM", "SWPP"]
EXPECTED_TYPES = ["D", "DF", "NG", "TI"]  # demand, day-ahead forecast, net generation, interchange

SILVER_TABLES = [
    "lh_silver.eia.tbl_region",
    "lh_silver.eia.tbl_fuel_type",
    "lh_silver.openmeteo.tbl_weather_actual",
    "lh_silver.openmeteo.tbl_weather_forecast",
]

GOLD_SCHEMA = "lh_gold.grid"
GOLD_TABLES = [
    "tbl_dim_region",
    "tbl_dim_date",
    "tbl_dim_hour",
    "tbl_dim_fuel",
    "tbl_dim_location",
    "tbl_fact_demand_hourly",
    "tbl_fact_peak_daily",
    "tbl_fact_generation_hourly",
]

run_id = run_id or f"manual-{uuid.uuid4()}"
run_started = run_started or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

log.info("Run ID      : %s", run_id)
log.info("Run started : %s", run_started)


def first_row(query):
    """Run a query that returns one row, and give back that row."""
    return spark.sql(query).first()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 3: Check Silver before changing anything
# 
# An empty Silver table would replace a good Gold table with an empty one, so these checks run first. If one fails, Gold is untouched.

# CELL ********************

last_hour = {}  # table name -> its newest hour, in seconds since 1970 (UTC)

for table in SILVER_TABLES:
    try:
        row = first_row(f"""
            SELECT COUNT(*) AS row_count,
                   unix_timestamp(MAX(period_utc)) AS last_second,
                   date_format(MIN(period_utc), 'yyyy-MM-dd HH:mm') AS first_period,
                   date_format(MAX(period_utc), 'yyyy-MM-dd HH:mm') AS last_period
            FROM {table}
        """)
    except Exception as error:
        raise RuntimeError(f"Cannot read {table}. Is LH_SILVER added to this notebook, and has the Silver pipeline run?") from error

    if row["row_count"] == 0:
        raise ValueError(f"{table} has no rows, so Gold would become empty. Nothing was changed. Run its Silver pipeline first")

    last_hour[table] = row["last_second"]
    log.info("%-42s %10d rows, %s to %s", table, row["row_count"], row["first_period"], row["last_period"])

# ----- Exactly the regions we expect -----
silver_regions = sorted(r["respondent_code"] for r in spark.sql("""
    SELECT respondent_code FROM lh_silver.eia.tbl_region
    UNION
    SELECT respondent_code FROM lh_silver.eia.tbl_fuel_type
""").collect())
if silver_regions != sorted(EXPECTED_REGIONS):
    raise ValueError(f"Regions in Silver are {silver_regions}, but expected {sorted(EXPECTED_REGIONS)}. Nothing was changed")

# ----- All four measures are there -----
silver_types = [r["type_code"] for r in spark.sql("SELECT DISTINCT type_code FROM lh_silver.eia.tbl_region").collect()]
missing_types = [t for t in EXPECTED_TYPES if t not in silver_types]
if missing_types:
    raise ValueError(f"These types in Silver eia.tbl_region are missing: {missing_types}. Nothing was changed")

# ----- Weather more than a day behind demand: warn, don't stop -----
for table in SILVER_TABLES[2:]:
    hours_behind = (last_hour["lh_silver.eia.tbl_region"] - last_hour[table]) / 3600
    if hours_behind > 24:
        log.warning("Weather ends %d hours before demand in %s. Those hours get empty weather columns", hours_behind, table)

log.info("Silver checks passed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 4: Create the Gold schema

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE SCHEMA IF NOT EXISTS lh_gold.grid

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 5: Dimensions
# 
# Small tables that describe the regions, days, hours, fuels and cities. Reports filter and group by them.
# 
# ### Regions
# 
# The time zone is the one **EIA publishes each operator in** (source: EIA-930 data reference tables), not the one on the map. MISO is mostly in Central time, but EIA publishes it in Eastern **Standard** Time all year, without daylight saving. `-05:00` means exactly that.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE lh_gold.grid.tbl_dim_region USING DELTA AS
# MAGIC WITH settings (region_code, time_zone, observes_dst) AS (
# MAGIC     VALUES
# MAGIC         ('CISO', 'America/Los_Angeles', TRUE),
# MAGIC         ('ERCO', 'America/Chicago',     TRUE),
# MAGIC         ('ISNE', 'America/New_York',    TRUE),
# MAGIC         ('MISO', '-05:00',              FALSE),
# MAGIC         ('NYIS', 'America/New_York',    TRUE),
# MAGIC         ('PJM',  'America/New_York',    TRUE),
# MAGIC         ('SWPP', 'America/Chicago',     TRUE)
# MAGIC ),
# MAGIC names AS (
# MAGIC     SELECT
# MAGIC         respondent_code,
# MAGIC         respondent_name,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY respondent_code ORDER BY period_utc DESC) AS newest_first
# MAGIC     FROM lh_silver.eia.tbl_region
# MAGIC     WHERE respondent_name IS NOT NULL
# MAGIC )
# MAGIC SELECT
# MAGIC     s.region_code,
# MAGIC     n.respondent_name AS region_name,
# MAGIC     s.time_zone,
# MAGIC     s.observes_dst
# MAGIC FROM settings AS s
# MAGIC LEFT JOIN names AS n
# MAGIC     ON n.respondent_code = s.region_code
# MAGIC    AND n.newest_first = 1

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Dates
# 
# Starts on **2021-12-31**, because the first UTC hours of 2022 are still 31 December in the US. Ends on 31 December of next year, so date filters in reports keep working.
# 
# Holidays are on their actual date, also when they fall on a weekend.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE lh_gold.grid.tbl_dim_date USING DELTA AS
# MAGIC WITH days AS (
# MAGIC     SELECT explode(sequence(DATE'2021-12-31', make_date(year(current_date()) + 1, 12, 31), INTERVAL 1 DAY)) AS date_key
# MAGIC ),
# MAGIC parts AS (
# MAGIC     SELECT
# MAGIC         date_key,
# MAGIC         year(date_key)        AS year,
# MAGIC         quarter(date_key)     AS quarter,
# MAGIC         month(date_key)       AS month,
# MAGIC         day(date_key)         AS day_of_month,
# MAGIC         weekday(date_key) + 1 AS day_of_week   -- 1 = Monday, 7 = Sunday
# MAGIC     FROM days
# MAGIC ),
# MAGIC described AS (
# MAGIC     SELECT
# MAGIC         *,
# MAGIC         CASE
# MAGIC             WHEN month IN (12, 1, 2) THEN 'Winter'
# MAGIC             WHEN month IN (3, 4, 5)  THEN 'Spring'
# MAGIC             WHEN month IN (6, 7, 8)  THEN 'Summer'
# MAGIC             ELSE 'Autumn'
# MAGIC         END AS season,
# MAGIC         -- January and February belong to the winter that started the year before
# MAGIC         CASE WHEN month IN (1, 2) THEN year - 1 ELSE year END AS season_start_year,
# MAGIC         CASE
# MAGIC             WHEN month = 1  AND day_of_month = 1                                       THEN "New Year's Day"
# MAGIC             WHEN month = 1  AND day_of_week = 1 AND day_of_month BETWEEN 15 AND 21     THEN "Martin Luther King Jr. Day"
# MAGIC             WHEN month = 2  AND day_of_week = 1 AND day_of_month BETWEEN 15 AND 21     THEN "Presidents' Day"
# MAGIC             WHEN month = 5  AND day_of_week = 1 AND day_of_month >= 25                 THEN "Memorial Day"
# MAGIC             WHEN month = 6  AND day_of_month = 19                                      THEN "Juneteenth"
# MAGIC             WHEN month = 7  AND day_of_month = 4                                       THEN "Independence Day"
# MAGIC             WHEN month = 9  AND day_of_week = 1 AND day_of_month <= 7                  THEN "Labor Day"
# MAGIC             WHEN month = 10 AND day_of_week = 1 AND day_of_month BETWEEN 8 AND 14      THEN "Columbus Day"
# MAGIC             WHEN month = 11 AND day_of_month = 11                                      THEN "Veterans Day"
# MAGIC             WHEN month = 11 AND day_of_week = 4 AND day_of_month BETWEEN 22 AND 28     THEN "Thanksgiving"
# MAGIC             WHEN month = 12 AND day_of_month = 25                                      THEN "Christmas Day"
# MAGIC         END AS holiday_name
# MAGIC     FROM parts
# MAGIC )
# MAGIC SELECT
# MAGIC     date_key,
# MAGIC     year,
# MAGIC     quarter,
# MAGIC     month,
# MAGIC     day_of_month,
# MAGIC     date_format(date_key, 'MMMM')    AS month_name,
# MAGIC     date_format(date_key, 'yyyy-MM') AS year_month,
# MAGIC     day_of_week,
# MAGIC     date_format(date_key, 'EEEE')    AS day_name,
# MAGIC     day_of_week IN (6, 7)            AS is_weekend,
# MAGIC     season,
# MAGIC     CASE
# MAGIC         WHEN season = 'Winter' THEN concat('Winter ', season_start_year, '-', right(CAST(season_start_year + 1 AS STRING), 2))
# MAGIC         ELSE concat(season, ' ', year)
# MAGIC     END AS season_label,
# MAGIC     holiday_name,
# MAGIC     holiday_name IS NOT NULL AS is_holiday,
# MAGIC     -- The six holidays the grid treats as off-peak days
# MAGIC     COALESCE(holiday_name IN ("New Year's Day", "Memorial Day", "Independence Day",
# MAGIC                               "Labor Day", "Thanksgiving", "Christmas Day"), FALSE) AS is_nerc_holiday
# MAGIC FROM described

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Hours
# 
# Hours are named by when they **end**. HE01 is midnight to 1 a.m., HE24 is 11 p.m. to midnight.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE lh_gold.grid.tbl_dim_hour USING DELTA AS
# MAGIC WITH hours AS (
# MAGIC     SELECT explode(sequence(1, 24)) AS hour_ending_local
# MAGIC )
# MAGIC SELECT
# MAGIC     hour_ending_local,
# MAGIC     concat('HE', lpad(CAST(hour_ending_local AS STRING), 2, '0'),
# MAGIC            ' (', lpad(CAST(hour_ending_local - 1 AS STRING), 2, '0'), ':00-',
# MAGIC            lpad(CAST(hour_ending_local AS STRING), 2, '0'), ':00)') AS hour_label,
# MAGIC     CASE
# MAGIC         WHEN hour_ending_local <= 6  THEN 'Night'
# MAGIC         WHEN hour_ending_local <= 12 THEN 'Morning'
# MAGIC         WHEN hour_ending_local <= 18 THEN 'Afternoon'
# MAGIC         ELSE 'Evening'
# MAGIC     END AS day_part
# MAGIC FROM hours

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Fuels
# 
# The mapping has every energy source code in EIA's reference tables. `SYS` ("All energy sources") is left out, because it is a total and would count everything twice.
# 
# EIA's name for `WAT` is "Hydro and pumped storage". Operators that report pumped storage separately use `PS` for it.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE lh_gold.grid.tbl_dim_fuel USING DELTA AS
# MAGIC WITH mapping (fuel_type_code, fuel_group, is_renewable, is_storage) AS (
# MAGIC     VALUES
# MAGIC         ('COL', 'Fossil',    FALSE, FALSE),   -- coal
# MAGIC         ('NG',  'Fossil',    FALSE, FALSE),   -- natural gas
# MAGIC         ('OIL', 'Fossil',    FALSE, FALSE),   -- petroleum
# MAGIC         ('NUC', 'Nuclear',   FALSE, FALSE),
# MAGIC         ('WAT', 'Renewable', TRUE,  FALSE),   -- hydro
# MAGIC         ('SUN', 'Renewable', TRUE,  FALSE),   -- solar
# MAGIC         ('SNB', 'Renewable', TRUE,  FALSE),   -- solar with integrated battery
# MAGIC         ('WND', 'Renewable', TRUE,  FALSE),   -- wind
# MAGIC         ('WNB', 'Renewable', TRUE,  FALSE),   -- wind with integrated battery
# MAGIC         ('GEO', 'Renewable', TRUE,  FALSE),   -- geothermal
# MAGIC         ('BAT', 'Storage',   FALSE, TRUE),    -- battery
# MAGIC         ('PS',  'Storage',   FALSE, TRUE),    -- pumped storage
# MAGIC         ('OES', 'Storage',   FALSE, TRUE),    -- other energy storage
# MAGIC         ('UES', 'Storage',   FALSE, TRUE),    -- unknown energy storage
# MAGIC         ('OTH', 'Other',     FALSE, FALSE),
# MAGIC         ('UNK', 'Other',     FALSE, FALSE)    -- unknown
# MAGIC ),
# MAGIC names AS (
# MAGIC     SELECT
# MAGIC         fuel_type_code,
# MAGIC         fuel_type_name,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY fuel_type_code ORDER BY period_utc DESC) AS newest_first
# MAGIC     FROM lh_silver.eia.tbl_fuel_type
# MAGIC     WHERE fuel_type_code <> 'SYS'
# MAGIC )
# MAGIC SELECT
# MAGIC     n.fuel_type_code,
# MAGIC     n.fuel_type_name,
# MAGIC     COALESCE(m.fuel_group, 'Unmapped') AS fuel_group,
# MAGIC     COALESCE(m.is_renewable, FALSE)    AS is_renewable,
# MAGIC     COALESCE(m.is_storage, FALSE)      AS is_storage
# MAGIC FROM names AS n
# MAGIC LEFT JOIN mapping AS m
# MAGIC     ON m.fuel_type_code = n.fuel_type_code
# MAGIC WHERE n.newest_first = 1

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Weather cities
# 
# `population_weight` is the city's share of its region's population, so the weights of one region add up to 1. Demand comes from where people live, so Houston counts more than San Antonio.
# 
# Populations: US Census Bureau, Vintage 2024, 1 July 2024, metro areas (`cbsa-est2024-alldata.csv`, column `POPESTIMATE2024`).
# 
# **One exception:** Santa Ana uses the Anaheim-Santa Ana-Irvine division (Orange County), not the whole Los Angeles metro area. The city of Los Angeles has its own utility outside CISO, and the full 12.9 million would make CISO's weather almost only Southern California.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE lh_gold.grid.tbl_dim_location USING DELTA AS
# MAGIC WITH populations (location_code, population) AS (
# MAGIC     VALUES
# MAGIC         ('CISO_SANTA_ANA',      3170435),   -- Orange County only, see the note above
# MAGIC         ('CISO_SAN_JOSE',       1995484),
# MAGIC         ('CISO_FRESNO',         1189557),
# MAGIC         ('ERCO_HOUSTON',        7796182),
# MAGIC         ('ERCO_DALLAS',         8344032),
# MAGIC         ('ERCO_SAN_ANTONIO',    2763006),
# MAGIC         ('ISNE_BOSTON',         5025517),
# MAGIC         ('ISNE_HARTFORD',       1169048),
# MAGIC         ('MISO_MINNEAPOLIS',    3757952),
# MAGIC         ('MISO_DETROIT',        4400578),
# MAGIC         ('MISO_ST_LOUIS',       2811927),
# MAGIC         ('MISO_NEW_ORLEANS',     966230),
# MAGIC         ('NYIS_NEW_YORK',      19940274),
# MAGIC         ('NYIS_BUFFALO',        1160172),
# MAGIC         ('PJM_PHILADELPHIA',    6330422),
# MAGIC         ('PJM_CHICAGO',         9408576),
# MAGIC         ('PJM_WASHINGTON',      6436489),
# MAGIC         ('PJM_COLUMBUS',        2225377),
# MAGIC         ('SWPP_OKLAHOMA_CITY',  1497821),
# MAGIC         ('SWPP_KANSAS_CITY',    2253579)
# MAGIC ),
# MAGIC cities AS (
# MAGIC     SELECT
# MAGIC         location_code,
# MAGIC         location_name,
# MAGIC         respondent_code,
# MAGIC         latitude,
# MAGIC         longitude,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY location_code ORDER BY period_utc DESC) AS newest_first
# MAGIC     FROM lh_silver.openmeteo.tbl_weather_actual
# MAGIC )
# MAGIC SELECT
# MAGIC     c.location_code,
# MAGIC     c.location_name   AS city_name,
# MAGIC     c.respondent_code AS region_code,
# MAGIC     c.latitude,
# MAGIC     c.longitude,
# MAGIC     CAST(p.population AS BIGINT) AS population,
# MAGIC     CAST(p.population * 1.0 / SUM(p.population) OVER (PARTITION BY c.respondent_code) AS DECIMAL(9,6)) AS population_weight
# MAGIC FROM cities AS c
# MAGIC LEFT JOIN populations AS p
# MAGIC     ON p.location_code = c.location_code
# MAGIC WHERE c.newest_first = 1

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 6: Dimension checks
# 
# Stops before the fact tables are built if a dimension is wrong. A fuel code without a mapping is only a warning, so a new EIA code never stops the daily load.

# CELL ********************

problems = []

regions = spark.table(f"{GOLD_SCHEMA}.tbl_dim_region").collect()
if sorted(r["region_code"] for r in regions) != sorted(EXPECTED_REGIONS):
    problems.append("tbl_dim_region doesn't have exactly the regions in EXPECTED_REGIONS (Step 2)")

cities = spark.table(f"{GOLD_SCHEMA}.tbl_dim_location").collect()
no_population = sorted(c["location_code"] for c in cities if c["population"] is None)
if no_population:
    problems.append(f"no population for {no_population}. Add it in Step 5, tbl_dim_location")

for region_code in EXPECTED_REGIONS:
    weights = [c["population_weight"] for c in cities if c["region_code"] == region_code and c["population_weight"] is not None]
    if not weights:
        problems.append(f"{region_code} has no weather city")
    elif abs(float(sum(weights)) - 1) > 0.0001:
        problems.append(f"the population weights of {region_code} add up to {sum(weights)}, not 1")

if problems:
    for problem in problems:
        log.error(problem)
    raise ValueError("Dimension checks failed: " + " | ".join(problems))

for fuel in spark.table(f"{GOLD_SCHEMA}.tbl_dim_fuel").orderBy("fuel_type_code").collect():
    if fuel["fuel_group"] == "Unmapped":
        log.warning("Fuel %s (%s) is Unmapped. Add it to the mapping in Step 5", fuel["fuel_type_code"], fuel["fuel_type_name"])
    else:
        log.info("Fuel %-4s %-40s %s", fuel["fuel_type_code"], fuel["fuel_type_name"], fuel["fuel_group"])

log.info("Dimension checks passed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 7: Every hour of every region, with its local time
# 
# One row per region and UTC hour, also for hours EIA has no data for. This way a gap is a visible row with empty values, not a missing row.
# 
# **This is the only place with time rules.** All three fact tables use this view.
# 
# EIA names an hour by when it **ends**: `05:00` is the hour from 04:00 to 05:00. To find the local day and hour, take the **start** of the hour (one hour earlier) and convert that to local time:
# 
# | `period_utc` | Region | Hour starts, local | `date_key` | `hour_ending_local` |
# |---|---|---|---|---|
# | 2025-01-15 06:00 | ERCO | 14 Jan 23:00 | 2025-01-14 | 24 |
# | 2025-01-15 07:00 | ERCO | 15 Jan 00:00 | 2025-01-15 | 1 |
# 
# ⚠️ **Take the hour off before converting, not after.** On the two days a year the clock changes, the other order gives a wrong hour.

# CELL ********************

hour_spine = spark.sql("""
    WITH all_periods AS (
        SELECT period_utc FROM lh_silver.eia.tbl_region
        UNION ALL
        SELECT period_utc FROM lh_silver.eia.tbl_fuel_type
    ),
    data_range AS (
        SELECT MIN(period_utc) AS first_period, MAX(period_utc) AS last_period
        FROM all_periods
    ),
    hours AS (
        SELECT explode(sequence(first_period, last_period, INTERVAL 1 HOUR)) AS period_utc
        FROM data_range
    )
    SELECT
        r.region_code,
        h.period_utc,
        from_utc_timestamp(h.period_utc, r.time_zone)                             AS period_local,
        to_date(from_utc_timestamp(h.period_utc - INTERVAL 1 HOUR, r.time_zone))  AS date_key,
        hour(from_utc_timestamp(h.period_utc - INTERVAL 1 HOUR, r.time_zone)) + 1 AS hour_ending_local
    FROM hours AS h
    CROSS JOIN lh_gold.grid.tbl_dim_region AS r
""")

# Create the view from the result, not with CREATE VIEW in SQL:
# a SQL view is saved as text, and Spark can't find lh_silver.eia.* when it reads that text again
hour_spine.createOrReplaceTempView("v_hour_spine")
log.info("Hour spine ready: %d rows", hour_spine.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 8: Hourly demand, forecast and weather
# 
# The main table. Silver has one row per measure (D, DF, NG, TI). Here they become columns, so the forecast and the actual are on the same row.
# 
# - **Weather of a region** is the average of its cities, weighted by population. If a city has no value for an hour, the others share its weight.
# - **Empty stays empty.** The weather forecast has no values from 2023-12-30 to 2024-01-19, and no humidity, wind or sun before that. Never read those as 0.
# - **`is_suspicious`** marks impossible values: demand or forecast is more than **3 times the region's median demand**. Example: SWPP on 2023-06-13 02:00 UTC has 3,621,097 MWh, about 113 times its median. The value stays as EIA published it.
# - **`is_complete`** marks the hours that count for accuracy: both demand and forecast are there, demand is above 0, and the hour is not suspicious.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE lh_gold.grid.tbl_fact_demand_hourly USING DELTA AS
# MAGIC WITH demand AS (
# MAGIC     SELECT
# MAGIC         respondent_code,
# MAGIC         period_utc,
# MAGIC         MAX(CASE WHEN type_code = 'D'  THEN value END) AS demand_mwh,
# MAGIC         MAX(CASE WHEN type_code = 'DF' THEN value END) AS forecast_mwh,
# MAGIC         MAX(CASE WHEN type_code = 'NG' THEN value END) AS net_generation_mwh,
# MAGIC         MAX(CASE WHEN type_code = 'TI' THEN value END) AS interchange_mwh
# MAGIC     FROM lh_silver.eia.tbl_region
# MAGIC     GROUP BY respondent_code, period_utc
# MAGIC ),
# MAGIC -- The normal size of each region, to recognise impossible values
# MAGIC medians AS (
# MAGIC     SELECT respondent_code, percentile_approx(demand_mwh, 0.5) AS median_mwh
# MAGIC     FROM demand
# MAGIC     WHERE demand_mwh > 0
# MAGIC     GROUP BY respondent_code
# MAGIC ),
# MAGIC -- Weighted average = SUM(value * weight) / SUM(weight of the cities that have a value)
# MAGIC weather_actual AS (
# MAGIC     SELECT
# MAGIC         l.region_code,
# MAGIC         w.period_utc,
# MAGIC         COUNT(w.temperature_c) AS weather_cities,
# MAGIC         CAST(ROUND(SUM(w.temperature_c * l.population_weight)
# MAGIC                    / SUM(CASE WHEN w.temperature_c IS NOT NULL THEN l.population_weight END), 2) AS DECIMAL(6,2)) AS temperature_c,
# MAGIC         CAST(ROUND(SUM(w.humidity_pct * l.population_weight)
# MAGIC                    / SUM(CASE WHEN w.humidity_pct IS NOT NULL THEN l.population_weight END), 2) AS DECIMAL(6,2)) AS humidity_pct,
# MAGIC         CAST(ROUND(SUM(w.wind_speed_kmh * l.population_weight)
# MAGIC                    / SUM(CASE WHEN w.wind_speed_kmh IS NOT NULL THEN l.population_weight END), 2) AS DECIMAL(6,2)) AS wind_speed_kmh,
# MAGIC         CAST(ROUND(SUM(w.solar_radiation_wm2 * l.population_weight)
# MAGIC                    / SUM(CASE WHEN w.solar_radiation_wm2 IS NOT NULL THEN l.population_weight END), 2) AS DECIMAL(8,2)) AS solar_radiation_wm2
# MAGIC     FROM lh_silver.openmeteo.tbl_weather_actual AS w
# MAGIC     INNER JOIN lh_gold.grid.tbl_dim_location AS l
# MAGIC         ON l.location_code = w.location_code
# MAGIC     GROUP BY l.region_code, w.period_utc
# MAGIC ),
# MAGIC weather_forecast AS (
# MAGIC     SELECT
# MAGIC         l.region_code,
# MAGIC         w.period_utc,
# MAGIC         CAST(ROUND(SUM(w.forecast_temperature_c * l.population_weight)
# MAGIC                    / SUM(CASE WHEN w.forecast_temperature_c IS NOT NULL THEN l.population_weight END), 2) AS DECIMAL(6,2)) AS forecast_temperature_c,
# MAGIC         CAST(ROUND(SUM(w.forecast_humidity_pct * l.population_weight)
# MAGIC                    / SUM(CASE WHEN w.forecast_humidity_pct IS NOT NULL THEN l.population_weight END), 2) AS DECIMAL(6,2)) AS forecast_humidity_pct,
# MAGIC         CAST(ROUND(SUM(w.forecast_wind_speed_kmh * l.population_weight)
# MAGIC                    / SUM(CASE WHEN w.forecast_wind_speed_kmh IS NOT NULL THEN l.population_weight END), 2) AS DECIMAL(6,2)) AS forecast_wind_speed_kmh,
# MAGIC         CAST(ROUND(SUM(w.forecast_solar_radiation_wm2 * l.population_weight)
# MAGIC                    / SUM(CASE WHEN w.forecast_solar_radiation_wm2 IS NOT NULL THEN l.population_weight END), 2) AS DECIMAL(8,2)) AS forecast_solar_radiation_wm2
# MAGIC     FROM lh_silver.openmeteo.tbl_weather_forecast AS w
# MAGIC     INNER JOIN lh_gold.grid.tbl_dim_location AS l
# MAGIC         ON l.location_code = w.location_code
# MAGIC     GROUP BY l.region_code, w.period_utc
# MAGIC )
# MAGIC SELECT
# MAGIC     s.region_code,
# MAGIC     s.period_utc,
# MAGIC     s.period_local,
# MAGIC     s.date_key,
# MAGIC     s.hour_ending_local,
# MAGIC     d.demand_mwh,
# MAGIC     d.forecast_mwh,
# MAGIC     d.net_generation_mwh,
# MAGIC     d.interchange_mwh,                                       -- positive = net export
# MAGIC     CAST(d.forecast_mwh - d.demand_mwh AS DECIMAL(18,2))      AS error_mwh,
# MAGIC     CAST(ABS(d.forecast_mwh - d.demand_mwh) AS DECIMAL(18,2)) AS abs_error_mwh,
# MAGIC     COALESCE(d.demand_mwh > 3 * m.median_mwh, FALSE)
# MAGIC         OR COALESCE(d.forecast_mwh > 3 * m.median_mwh, FALSE) AS is_suspicious,
# MAGIC     COALESCE(d.demand_mwh > 0
# MAGIC              AND d.demand_mwh   <= 3 * m.median_mwh
# MAGIC              AND d.forecast_mwh <= 3 * m.median_mwh, FALSE)   AS is_complete,   -- FALSE when demand or forecast is empty
# MAGIC     CAST(d.net_generation_mwh - d.interchange_mwh - d.demand_mwh AS DECIMAL(18,2)) AS balance_gap_mwh,
# MAGIC     a.temperature_c,
# MAGIC     a.humidity_pct,
# MAGIC     a.wind_speed_kmh,
# MAGIC     a.solar_radiation_wm2,
# MAGIC     f.forecast_temperature_c,
# MAGIC     f.forecast_humidity_pct,
# MAGIC     f.forecast_wind_speed_kmh,
# MAGIC     f.forecast_solar_radiation_wm2,
# MAGIC     CAST(f.forecast_temperature_c - a.temperature_c AS DECIMAL(6,2)) AS temperature_error_c,
# MAGIC     CAST(COALESCE(a.weather_cities, 0) AS INT) AS weather_cities
# MAGIC FROM v_hour_spine AS s
# MAGIC LEFT JOIN demand AS d
# MAGIC     ON d.respondent_code = s.region_code AND d.period_utc = s.period_utc
# MAGIC LEFT JOIN medians AS m
# MAGIC     ON m.respondent_code = s.region_code
# MAGIC LEFT JOIN weather_actual AS a
# MAGIC     ON a.region_code = s.region_code AND a.period_utc = s.period_utc
# MAGIC LEFT JOIN weather_forecast AS f
# MAGIC     ON f.region_code = s.region_code AND f.period_utc = s.period_utc

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 9: Daily peaks
# 
# One row per region and local day: how high was the peak, at what hour, and what did the forecast say?
# 
# - **`hours_in_day`** is how many hours the day **should** have: 24, or 23 and 25 on the days the clock changes. It comes from the time zone, not from counting rows. The newest local day is always unfinished, and counting rows would call it complete.
# - **`is_complete_day`**: use only these days for peak accuracy. A day with missing hours may be missing its peak.
# - **Suspicious hours are skipped**, so an impossible value never becomes the peak. `is_suspicious` marks a day with at least one such hour, and that day is never a complete day.
# - If two hours have the same peak, the earliest one wins, so results never change between runs.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE lh_gold.grid.tbl_fact_peak_daily USING DELTA AS
# MAGIC WITH usable AS (
# MAGIC     -- Empty the values of suspicious hours, so they cannot become the peak
# MAGIC     SELECT
# MAGIC         region_code,
# MAGIC         date_key,
# MAGIC         period_utc,
# MAGIC         hour_ending_local,
# MAGIC         is_suspicious,
# MAGIC         is_complete,
# MAGIC         CASE WHEN NOT is_suspicious THEN demand_mwh END   AS demand_mwh,
# MAGIC         CASE WHEN NOT is_suspicious THEN forecast_mwh END AS forecast_mwh,
# MAGIC         error_mwh,
# MAGIC         abs_error_mwh,
# MAGIC         temperature_c,
# MAGIC         forecast_temperature_c
# MAGIC     FROM lh_gold.grid.tbl_fact_demand_hourly
# MAGIC ),
# MAGIC ranked AS (
# MAGIC     SELECT
# MAGIC         *,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY region_code, date_key
# MAGIC                            ORDER BY demand_mwh DESC NULLS LAST, hour_ending_local, period_utc)   AS demand_rank,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY region_code, date_key
# MAGIC                            ORDER BY forecast_mwh DESC NULLS LAST, hour_ending_local, period_utc) AS forecast_rank
# MAGIC     FROM usable
# MAGIC ),
# MAGIC daily AS (
# MAGIC     SELECT
# MAGIC         region_code,
# MAGIC         date_key,
# MAGIC         SUM(CASE WHEN is_complete THEN 1 ELSE 0 END) AS hours_complete,
# MAGIC         MAX(CASE WHEN is_suspicious THEN 1 ELSE 0 END) AS has_suspicious_hour,
# MAGIC         MAX(demand_mwh)   AS peak_demand_mwh,
# MAGIC         MAX(CASE WHEN demand_rank = 1 AND demand_mwh IS NOT NULL THEN hour_ending_local END)     AS peak_hour_actual,
# MAGIC         MAX(CASE WHEN demand_rank = 1 AND demand_mwh IS NOT NULL THEN forecast_mwh END)          AS forecast_at_actual_peak_mwh,
# MAGIC         MAX(forecast_mwh) AS peak_forecast_mwh,
# MAGIC         MAX(CASE WHEN forecast_rank = 1 AND forecast_mwh IS NOT NULL THEN hour_ending_local END) AS peak_hour_forecast,
# MAGIC         SUM(CASE WHEN is_complete THEN demand_mwh END)    AS daily_demand_mwh,
# MAGIC         SUM(CASE WHEN is_complete THEN forecast_mwh END)  AS daily_forecast_mwh,
# MAGIC         SUM(CASE WHEN is_complete THEN error_mwh END)     AS daily_error_mwh,
# MAGIC         SUM(CASE WHEN is_complete THEN abs_error_mwh END) AS daily_abs_error_mwh,
# MAGIC         MAX(temperature_c)          AS max_temperature_c,
# MAGIC         MIN(temperature_c)          AS min_temperature_c,
# MAGIC         MAX(forecast_temperature_c) AS max_forecast_temperature_c,
# MAGIC         MIN(forecast_temperature_c) AS min_forecast_temperature_c
# MAGIC     FROM ranked
# MAGIC     GROUP BY region_code, date_key
# MAGIC ),
# MAGIC with_day_length AS (
# MAGIC     SELECT
# MAGIC         d.*,
# MAGIC         -- Hours from this local midnight to the next one
# MAGIC         CAST((unix_timestamp(to_utc_timestamp(CAST(date_add(d.date_key, 1) AS TIMESTAMP), r.time_zone))
# MAGIC             - unix_timestamp(to_utc_timestamp(CAST(d.date_key AS TIMESTAMP), r.time_zone))) / 3600 AS INT) AS hours_in_day
# MAGIC     FROM daily AS d
# MAGIC     INNER JOIN lh_gold.grid.tbl_dim_region AS r
# MAGIC         ON r.region_code = d.region_code
# MAGIC )
# MAGIC SELECT
# MAGIC     region_code,
# MAGIC     date_key,
# MAGIC     hours_in_day,
# MAGIC     CAST(hours_complete AS INT)   AS hours_complete,
# MAGIC     hours_complete = hours_in_day AS is_complete_day,
# MAGIC     has_suspicious_hour = 1       AS is_suspicious,
# MAGIC     peak_demand_mwh,
# MAGIC     peak_hour_actual,
# MAGIC     forecast_at_actual_peak_mwh,
# MAGIC     peak_forecast_mwh,
# MAGIC     peak_hour_forecast,
# MAGIC     CAST(peak_forecast_mwh - peak_demand_mwh AS DECIMAL(18,2))           AS peak_magnitude_error_mwh,
# MAGIC     CAST(forecast_at_actual_peak_mwh - peak_demand_mwh AS DECIMAL(18,2)) AS at_peak_error_mwh,
# MAGIC     peak_hour_forecast - peak_hour_actual                                AS peak_hour_shift,
# MAGIC     peak_hour_forecast = peak_hour_actual                                AS is_peak_hour_hit,
# MAGIC     CAST(daily_demand_mwh AS DECIMAL(18,2))    AS daily_demand_mwh,
# MAGIC     CAST(daily_forecast_mwh AS DECIMAL(18,2))  AS daily_forecast_mwh,
# MAGIC     CAST(daily_error_mwh AS DECIMAL(18,2))     AS daily_error_mwh,
# MAGIC     CAST(daily_abs_error_mwh AS DECIMAL(18,2)) AS daily_abs_error_mwh,
# MAGIC     max_temperature_c,
# MAGIC     min_temperature_c,
# MAGIC     max_forecast_temperature_c,
# MAGIC     min_forecast_temperature_c
# MAGIC FROM with_day_length

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 10: Hourly generation by fuel
# 
# One row per region, hour and fuel. It is a separate table because demand would otherwise repeat once per fuel, and a sum would be about 10 times too large.
# 
# A negative value is normal for storage: it is charging.
# 
# **`is_suspicious`**: one fuel alone is more than 3 times the region's median **demand**, which is impossible. It is not compared with the fuel's own median, because that is 0 for solar. Filter on `is_suspicious = FALSE` when you add up generation.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE lh_gold.grid.tbl_fact_generation_hourly USING DELTA AS
# MAGIC WITH medians AS (
# MAGIC     SELECT region_code, percentile_approx(demand_mwh, 0.5) AS median_mwh
# MAGIC     FROM lh_gold.grid.tbl_fact_demand_hourly
# MAGIC     WHERE demand_mwh > 0
# MAGIC     GROUP BY region_code
# MAGIC )
# MAGIC SELECT
# MAGIC     s.region_code,
# MAGIC     s.period_utc,
# MAGIC     g.fuel_type_code,
# MAGIC     s.period_local,
# MAGIC     s.date_key,
# MAGIC     s.hour_ending_local,
# MAGIC     g.value AS generation_mwh,
# MAGIC     COALESCE(ABS(g.value) > 3 * m.median_mwh, FALSE) AS is_suspicious
# MAGIC FROM lh_silver.eia.tbl_fuel_type AS g
# MAGIC INNER JOIN v_hour_spine AS s
# MAGIC     ON s.region_code = g.respondent_code AND s.period_utc = g.period_utc
# MAGIC LEFT JOIN medians AS m
# MAGIC     ON m.region_code = g.respondent_code
# MAGIC WHERE g.fuel_type_code <> 'SYS'

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 11: Fact checks
# 
# Stops the run if a fact table has duplicates, lost rows, or totals that differ from Silver.

# CELL ********************

DEMAND = f"{GOLD_SCHEMA}.tbl_fact_demand_hourly"
PEAK = f"{GOLD_SCHEMA}.tbl_fact_peak_daily"
GENERATION = f"{GOLD_SCHEMA}.tbl_fact_generation_hourly"

problems = []

# ----- One row per key -----
FACT_KEYS = {
    DEMAND: "region_code, period_utc",
    PEAK: "region_code, date_key",
    GENERATION: "region_code, period_utc, fuel_type_code",
}
for table, keys in FACT_KEYS.items():
    duplicates = first_row(f"""
        SELECT COUNT(*) AS n
        FROM (SELECT {keys} FROM {table} GROUP BY {keys} HAVING COUNT(*) > 1) AS d
    """)["n"]
    if duplicates > 0:
        problems.append(f"{table} has {duplicates} duplicate keys ({keys})")

# ----- Demand has every hour for every region -----
row = first_row(f"""
    SELECT COUNT(*) AS row_count,
           (unix_timestamp(MAX(period_utc)) - unix_timestamp(MIN(period_utc))) / 3600 + 1 AS hours
    FROM {DEMAND}
""")
expected_rows = int(row["hours"]) * len(EXPECTED_REGIONS)
if row["row_count"] != expected_rows:
    problems.append(f"{DEMAND} has {row['row_count']} rows, but {expected_rows} were expected (regions x hours)")

# ----- Same demand and forecast totals as Silver -----
gold = first_row(f"SELECT SUM(demand_mwh) AS demand, SUM(forecast_mwh) AS forecast FROM {DEMAND}")
silver = first_row("""
    SELECT SUM(CASE WHEN type_code = 'D'  THEN value END) AS demand,
           SUM(CASE WHEN type_code = 'DF' THEN value END) AS forecast
    FROM lh_silver.eia.tbl_region
""")
for name in ("demand", "forecast"):
    if gold[name] != silver[name]:
        problems.append(f"total {name} is {gold[name]} in Gold, but {silver[name]} in Silver")

# ----- No generation rows lost -----
gold_rows = first_row(f"SELECT COUNT(*) AS n FROM {GENERATION}")["n"]
silver_rows = first_row("SELECT COUNT(*) AS n FROM lh_silver.eia.tbl_fuel_type WHERE fuel_type_code <> 'SYS'")["n"]
if gold_rows != silver_rows:
    problems.append(f"{GENERATION} has {gold_rows} rows, but Silver has {silver_rows}")

# ----- Days have 23, 24 or 25 hours, and MISO always 24 -----
bad_days = first_row(f"""
    SELECT COUNT(*) AS n FROM {PEAK}
    WHERE hours_in_day NOT IN (23, 24, 25)
       OR (region_code = 'MISO' AND hours_in_day <> 24)
       OR hours_complete > hours_in_day
""")["n"]
if bad_days > 0:
    problems.append(f"{PEAK} has {bad_days} days with a wrong number of hours. Check the time rules in Step 7")

# ----- Every day is in the date table -----
missing_dates = first_row(f"""
    SELECT COUNT(DISTINCT f.date_key) AS n
    FROM (SELECT date_key FROM {DEMAND} UNION SELECT date_key FROM {GENERATION}) AS f
    LEFT JOIN {GOLD_SCHEMA}.tbl_dim_date AS d ON d.date_key = f.date_key
    WHERE d.date_key IS NULL
""")["n"]
if missing_dates > 0:
    problems.append(f"{missing_dates} days in the facts are not in tbl_dim_date. Check its start date in Step 5")

if problems:
    for problem in problems:
        log.error(problem)
    raise ValueError("Fact checks failed: " + " | ".join(problems))

log.info("Fact checks passed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 12: Data quality report
# 
# Only writes to the log, never stops the run. Use it to see where EIA data has gaps, and whether a value looks impossible.
# 
# **Suspicious** hours are the ones flagged in Steps 8 and 10. They don't count for accuracy. Demand of 0 or lower doesn't count either: it is a missing value that EIA published as 0.

# CELL ********************

quality = spark.sql(f"""
    SELECT f.region_code,
           COUNT(*)                                       AS hours,
           COUNT(*) - COUNT(f.demand_mwh)                 AS no_demand,
           COUNT(*) - COUNT(f.forecast_mwh)               AS no_forecast,
           COUNT(*) - COUNT(f.net_generation_mwh)         AS no_generation,
           COUNT(*) - COUNT(f.interchange_mwh)            AS no_interchange,
           COUNT(*) - COUNT(f.temperature_c)              AS no_weather,
           SUM(CASE WHEN f.demand_mwh <= 0 THEN 1 ELSE 0 END) AS zero_demand
    FROM {DEMAND} AS f
    GROUP BY f.region_code
    ORDER BY f.region_code
""").collect()

log.info("Empty hours per region:")
for q in quality:
    log.info(
        "    %-5s %6d hours | no demand %d | no forecast %d | no generation %d | no interchange %d | no weather %d",
        q["region_code"], q["hours"], q["no_demand"], q["no_forecast"], q["no_generation"], q["no_interchange"], q["no_weather"],
    )
    if q["zero_demand"] > 0:
        log.info("    %-5s %d hours have demand of 0 or lower, left out of accuracy", q["region_code"], q["zero_demand"])

suspicious = spark.sql(f"""
    SELECT region_code, date_format(period_utc, 'yyyy-MM-dd HH:mm') AS period,
           concat('demand ', COALESCE(CAST(demand_mwh AS STRING), 'empty'),
                  ', forecast ', COALESCE(CAST(forecast_mwh AS STRING), 'empty')) AS what
    FROM {DEMAND}
    WHERE is_suspicious
    UNION ALL
    SELECT region_code, date_format(period_utc, 'yyyy-MM-dd HH:mm') AS period,
           concat('fuel ', fuel_type_code, ' ', CAST(generation_mwh AS STRING)) AS what
    FROM {GENERATION}
    WHERE is_suspicious
    ORDER BY region_code, period, what
""").collect()

log.info("Suspicious values: %d", len(suspicious))
for x in suspicious[:20]:  # the first 20 are enough to see what is going on
    log.warning("    %-5s %s UTC: suspicious %s", x["region_code"], x["period"], x["what"])

log.info("Months with the most incomplete hours:")
for m in spark.sql(f"""
    SELECT region_code, date_format(date_key, 'yyyy-MM') AS year_month, COUNT(*) AS incomplete_hours
    FROM {DEMAND}
    WHERE NOT is_complete
    GROUP BY region_code, date_format(date_key, 'yyyy-MM')
    ORDER BY incomplete_hours DESC, region_code, year_month
    LIMIT 10
""").collect():
    log.info("    %-5s %s: %d", m["region_code"], m["year_month"], m["incomplete_hours"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 13: Send the result to the pipeline
# 
# The pipeline reads this as `exitValue` and writes one row per table to `log.tbl_pipeline_run`. The window is the hours of data in Gold. It always starts at the beginning, because every run rebuilds everything.

# CELL ********************

window_end = first_row(f"SELECT date_format(MAX(period_utc), 'yyyy-MM-dd HH:mm') AS t FROM {DEMAND}")["t"]

tables = []
for name in GOLD_TABLES:
    row_count = spark.table(f"{GOLD_SCHEMA}.{name}").count()
    log.info("%-30s %10d rows", name, row_count)
    tables.append({
        "target_table": f"grid.{name}",
        "rows": row_count,
        "window_start": "beginning",
        "window_end": window_end,
    })

notebookutils.notebook.exit(json.dumps({"tables": tables}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
