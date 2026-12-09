# Databricks notebook source
# MAGIC %md # GEFS Pipeline Configuration
# Shared config imported by all notebooks

# COMMAND ----------

# DBTITLE 1,Pipeline Parameters
# dbutils.widgets.text("catalog", "vitol_demo")
# dbutils.widgets.text("schema", "gefs")
# dbutils.widgets.text("gefs_date", "20261201")
# dbutils.widgets.text("gefs_run", "00")

CATALOG     = dbutils.widgets.get("catalog") if dbutils.widgets.getAll().get("catalog") else "serverless_stable_3n0ihb_catalog"
SCHEMA      = dbutils.widgets.get("schema")  if dbutils.widgets.getAll().get("schema")  else "gefs"
GEFS_DATE   = "20261201"   # NOAA run date
GEFS_RUN    = "00"         # 00z initialisation
GEFS_MEMBER = "gec00"      # control run; add gep01..gep30 for full ensemble

# Forecast hours: 0-120 h (every 24h = 6 files, demo)
# Change to range(0, 241, 6) for full 10-day, 41-file run
FORECAST_HOURS = list(range(0, 121, 24))   # [0, 24, 48, 72, 96, 120]

# S3 public bucket – no credentials required
GEFS_S3_BASE = (
    f"s3://noaa-gefs-pds/gefs.{GEFS_DATE}/{GEFS_RUN}/atmos/pgrb2sp25"
)
GEFS_HTTPS_BASE = (
    f"https://noaa-gefs-pds.s3.amazonaws.com/gefs.{GEFS_DATE}/{GEFS_RUN}/atmos/pgrb2sp25"
)
COUNTRIES_URL = "https://datahub.io/core/geo-countries/r/countries.geojson"

# Unity Catalog table names
TBL_COUNTRIES    = f"{CATALOG}.{SCHEMA}.country_polygons"
TBL_GRID_MAP     = f"{CATALOG}.{SCHEMA}.grid_country_map"
TBL_GEFS_RAW     = f"{CATALOG}.{SCHEMA}.gefs_raw"
TBL_COUNTRY_STATS = f"{CATALOG}.{SCHEMA}.country_stats"

# 10 atmospheric variables to extract
# (output_name, cfgrib_shortName, typeOfLevel, level, unit, description)
VARIABLES = [
    ("temperature_2m",        "2t",   "heightAboveGround",  2,   "K",      "2-m temperature"),
    ("wind_u_10m",            "10u",  "heightAboveGround",  10,  "m/s",    "10-m U-wind"),
    ("wind_v_10m",            "10v",  "heightAboveGround",  10,  "m/s",    "10-m V-wind"),
    ("precipitation",         "tp",   "surface",            0,   "m",      "Total accumulated precipitation"),
    ("relative_humidity_2m",  "2r",   "heightAboveGround",  2,   "%",      "2-m relative humidity"),
    ("sea_level_pressure",    "prmsl","meanSea",            0,   "Pa",     "Mean sea-level pressure"),
    ("solar_radiation",       "dswrf","surface",            0,   "W/m2",   "Downward SW radiation flux"),
    ("total_cloud_cover",     "tcc",  "entireAtmosphere",   0,   "%",      "Total cloud cover"),
    ("specific_humidity_2m",  "2sh",  "heightAboveGround",  2,   "kg/kg",  "2-m specific humidity"),
    ("cape",                  "cape", "surface",            0,   "J/kg",   "CAPE"),
]
VAR_NAMES = [v[0] for v in VARIABLES]

print(f"Catalog  : {CATALOG}.{SCHEMA}")
print(f"GEFS run : {GEFS_DATE}/{GEFS_RUN}z  member={GEFS_MEMBER}")
print(f"Hours    : {FORECAST_HOURS}")
print(f"Variables: {VAR_NAMES}")
