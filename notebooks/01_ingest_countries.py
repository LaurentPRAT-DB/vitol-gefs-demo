# Databricks notebook source
# MAGIC %md # Step 1 — Ingest Country Polygons
# MAGIC Downloads geo-countries GeoJSON and writes to `country_polygons` Delta table.

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
import requests, json
import geopandas as gpd
from shapely import wkt
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

# COMMAND ----------
# DBTITLE 1,Idempotency check — skip if already populated
def _table_populated(tbl: str) -> bool:
    try:
        return spark.table(tbl).limit(1).count() > 0
    except Exception:
        return False

if _table_populated(TBL_COUNTRIES):
    print(f"SKIP: {TBL_COUNTRIES} already exists and has rows — country data is static.")
    dbutils.notebook.exit("SKIP")

# COMMAND ----------
# DBTITLE 1,Download GeoJSON
print(f"Downloading: {COUNTRIES_URL}")
resp = requests.get(COUNTRIES_URL, timeout=60)
resp.raise_for_status()
geojson = resp.json()
print(f"Features: {len(geojson['features'])}")

# COMMAND ----------
# DBTITLE 1,Parse → rows with WKT geometry
rows = []
for feat in geojson["features"]:
    props = feat.get("properties", {})
    name = props.get("ADMIN") or props.get("name") or props.get("NAME") or "Unknown"
    iso3 = props.get("ISO_A3", "")
    geom = feat.get("geometry")
    if geom is None:
        continue
    # Convert to Shapely, simplify to reduce storage, store as WKT
    from shapely.geometry import shape
    s = shape(geom)
    # Simplify slightly (0.01°) to cut table size without hurting 0.25° grid joins
    s = s.simplify(0.01, preserve_topology=True)
    rows.append((name, iso3, s.wkt))

print(f"Parsed {len(rows)} countries")

# COMMAND ----------
# DBTITLE 1,Write to Delta
schema = StructType([
    StructField("country_name", StringType(), False),
    StructField("iso3",         StringType(), True),
    StructField("geometry_wkt", StringType(), False),
])

df = spark.createDataFrame(rows, schema)

# Catalog already exists (serverless_stable_3n0ihb_catalog is a workspace catalog)
# DO NOT run CREATE CATALOG — this metastore is at the 5000-catalog limit
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

(df.write
   .format("delta")
   .mode("overwrite")
   .saveAsTable(TBL_COUNTRIES))

print(f"Written {df.count()} rows → {TBL_COUNTRIES}")
display(spark.table(TBL_COUNTRIES).drop("geometry_wkt"))

# COMMAND ----------
# DBTITLE 1,Create UC Volume for GEFS Parquet uploads (idempotent)
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.gefs_raw_parquet
    COMMENT 'Pre-converted GEFS GRIB2 Parquet files from local_ingest/convert_gefs_local.py'
""")
print(f"Volume ready: /Volumes/{CATALOG}/{SCHEMA}/gefs_raw_parquet/")
