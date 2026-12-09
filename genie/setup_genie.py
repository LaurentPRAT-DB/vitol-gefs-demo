# Databricks notebook source
# MAGIC %md # Genie Space Setup — GEFS Forecast Analytics
# MAGIC Idempotent: finds existing space by name or creates a new one.
# MAGIC Outputs the space ID to notebook exit value (used by install.sh).

# COMMAND ----------
# MAGIC %run ../notebooks/00_config

# COMMAND ----------
from databricks.sdk import WorkspaceClient

GENIE_SPACE_NAME = "GEFS Forecast Analytics"
GENIE_DESCRIPTION = (
    "Ask questions about NOAA GEFS ensemble forecast statistics. "
    "Covers average, minimum, and maximum of 7 atmospheric variables "
    "(temperature, wind U/V, precipitation, relative humidity, "
    "sea-level pressure, CAPE) per country and forecast hour."
)
GENIE_TABLES = [TBL_COUNTRY_STATS, TBL_COUNTRIES]
SAMPLE_QUESTIONS = [
    "Which 10 countries have the highest average temperature at forecast hour 0?",
    "Compare average precipitation between Germany and France across all forecast hours.",
    "Show wind speed (U and V components) for the United States at hour 48.",
    "Which countries have CAPE above 500 J/kg at any forecast hour?",
    "What is the average temperature trend for Australia over the 5-day forecast?",
    "List countries with the highest sea level pressure at hour 72.",
    "Which European countries have relative humidity above 80% at hour 24?",
    "Show me the sea-level pressure for Japan across all forecast hours.",
]

# COMMAND ----------
# DBTITLE 1,Find existing or create Genie space
w = WorkspaceClient()

space_id = None
try:
    for s in w.genie.list_spaces():
        if s.display_name == GENIE_SPACE_NAME:
            space_id = s.space_id
            print(f"Found existing space: {space_id}  ('{GENIE_SPACE_NAME}')")
            break
except Exception as e:
    print(f"Error listing spaces: {e}")

if space_id is None:
    warehouses = list(w.warehouses.list())
    wh = next((wh for wh in warehouses if wh.state and wh.state.value == "RUNNING"), warehouses[0])
    space = w.genie.create_space(
        display_name=GENIE_SPACE_NAME,
        description=GENIE_DESCRIPTION,
        warehouse_id=wh.id,
        table_identifiers=GENIE_TABLES,
    )
    space_id = space.space_id
    print(f"Created new space: {space_id}")

# COMMAND ----------
print(f"\nGenie Space ID: {space_id}")
print(f"Name          : {GENIE_SPACE_NAME}")
print(f"Tables        : {GENIE_TABLES}")
dbutils.notebook.exit(space_id)
