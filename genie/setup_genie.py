# Databricks notebook source
# MAGIC %md # Create Genie Space for GEFS Country Stats
# MAGIC Run this once after the pipeline has populated `country_stats`.

# COMMAND ----------
# MAGIC %run ../notebooks/00_config

# COMMAND ----------
# DBTITLE 1,Collect space config
GENIE_SPACE_NAME = "GEFS Forecast Analytics"
GENIE_DESCRIPTION = (
    "Ask questions about NOAA GEFS ensemble forecast statistics. "
    "Data covers average, minimum, and maximum of 10 atmospheric variables "
    "(temperature, wind, precipitation, humidity, pressure, solar radiation, "
    "cloud cover, CAPE) per country and forecast hour."
)

# Tables the Genie space will reference
GENIE_TABLES = [
    TBL_COUNTRY_STATS,
    TBL_COUNTRIES,
]

SAMPLE_QUESTIONS = [
    "Which 10 countries have the highest average temperature at forecast hour 0?",
    "Compare average precipitation between Germany and France across all forecast hours.",
    "Show wind speed (U and V components) for the United States at hour 48.",
    "Which countries have CAPE above 500 J/kg at any forecast hour?",
    "What is the average temperature trend for Australia over the 5-day forecast?",
    "List countries with the highest solar radiation at hour 72.",
    "Which European countries have total cloud cover above 80% at hour 24?",
    "Show me the sea-level pressure for Japan across all forecast hours.",
]

# COMMAND ----------
# DBTITLE 1,Create Genie Space via SDK
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dashboards import GenieSpace

w = WorkspaceClient()

# Get warehouse ID (Genie needs a SQL warehouse)
warehouses = w.warehouses.list()
warehouse = next(
    (wh for wh in warehouses if wh.state and wh.state.value == "RUNNING"),
    next(iter(warehouses), None)
)
if warehouse is None:
    raise RuntimeError("No SQL warehouses found — start one first")
warehouse_id = warehouse.id
print(f"Using warehouse: {warehouse.name} ({warehouse_id})")

# COMMAND ----------
space = w.genie.create_space(
    display_name=GENIE_SPACE_NAME,
    description=GENIE_DESCRIPTION,
    warehouse_id=warehouse_id,
    table_identifiers=GENIE_TABLES,
)

print(f"\nGenie Space created!")
print(f"  ID  : {space.space_id}")
print(f"  Name: {space.display_name}")
print(f"\nAdd this to app/.env:")
print(f"  GENIE_SPACE_ID={space.space_id}")

# COMMAND ----------
# DBTITLE 1,Add sample questions as curated prompts
for q in SAMPLE_QUESTIONS:
    try:
        w.genie.create_message(space.space_id, content=q)
    except Exception as e:
        print(f"  Skipped question (non-fatal): {e}")

print(f"\nSample questions registered: {len(SAMPLE_QUESTIONS)}")
dbutils.notebook.exit(space.space_id)
