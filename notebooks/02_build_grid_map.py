# Databricks notebook source
# MAGIC %md # Step 2 — Build Grid-Country Lookup
# MAGIC GEFS uses a fixed 0.25° global grid (721 × 1440 ≈ 1.04 M points).
# MAGIC We pre-compute which country each grid point falls in once and reuse as a join key.

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
import numpy as np
import geopandas as gpd
from shapely.geometry import Point, box
from shapely import wkt as shapely_wkt
import pandas as pd
from pyspark.sql.types import StructType, StructField, FloatType, StringType

# COMMAND ----------
# DBTITLE 1,Idempotency check — grid-country map depends only on the GEFS grid + country polygons
def _table_populated(tbl: str) -> bool:
    try:
        return spark.table(tbl).limit(1).count() > 0
    except Exception:
        return False

if _table_populated(TBL_GRID_MAP):
    print(f"SKIP: {TBL_GRID_MAP} already exists — GEFS grid is fixed, map never changes.")
    dbutils.notebook.exit("SKIP")

# COMMAND ----------
# DBTITLE 1,Load country polygons from Delta
countries_pd = spark.table(TBL_COUNTRIES).toPandas()
countries_gdf = gpd.GeoDataFrame(
    countries_pd,
    geometry=countries_pd["geometry_wkt"].apply(shapely_wkt.loads),
    crs="EPSG:4326",
)
countries_gdf = countries_gdf[["country_name", "iso3", "geometry"]].copy()
print(f"Loaded {len(countries_gdf)} country polygons")

# COMMAND ----------
# DBTITLE 1,Generate 0.25° global grid
# GEFS pgrb2sp25: lat -90..90 step 0.25, lon 0..359.75 step 0.25
lats = np.arange(-90.0,  90.25, 0.25, dtype=np.float32)
lons = np.arange(  0.0, 360.00, 0.25, dtype=np.float32)
lat_grid, lon_grid = np.meshgrid(lats, lons, indexing="ij")  # (721, 1440)

flat_lats = lat_grid.ravel()
flat_lons = lon_grid.ravel()
# Remap lons 180..360 → -180..0 for EPSG:4326 compatibility
flat_lons_wgs84 = np.where(flat_lons > 180, flat_lons - 360, flat_lons).astype(np.float32)
n_points = len(flat_lats)
print(f"Grid points: {n_points:,}")

# COMMAND ----------
# DBTITLE 1,Spatial join — assign country to each grid point
# Split into chunks so geopandas doesn't OOM on driver
CHUNK = 100_000
records = []

for i in range(0, n_points, CHUNK):
    lat_chunk = flat_lats[i : i + CHUNK]
    lon_chunk = flat_lons_wgs84[i : i + CHUNK]
    lon_orig  = flat_lons[i : i + CHUNK]

    pts = gpd.GeoDataFrame(
        {"lat": lat_chunk, "lon": lon_orig},
        geometry=[Point(x, y) for x, y in zip(lon_chunk, lat_chunk)],
        crs="EPSG:4326",
    )
    # Use sjoin with 'within' predicate
    joined = gpd.sjoin(pts, countries_gdf[["country_name", "geometry"]],
                       how="left", predicate="within")
    # Border points touching multiple polygons produce duplicate rows — keep first
    joined = joined[~joined.index.duplicated(keep="first")]
    pts["country_name"] = joined["country_name"].values
    records.append(pts[["lat", "lon", "country_name"]])

    if (i // CHUNK) % 5 == 0:
        print(f"  processed {min(i + CHUNK, n_points):,}/{n_points:,} points")

grid_pd = pd.concat(records, ignore_index=True)
land_pct = grid_pd["country_name"].notna().mean() * 100
print(f"Land coverage: {land_pct:.1f}% of grid points assigned a country")

# COMMAND ----------
# DBTITLE 1,Write Grid-Country Lookup to Delta
schema = StructType([
    StructField("lat",          FloatType(),  False),
    StructField("lon",          FloatType(),  False),
    StructField("country_name", StringType(), True),
])

df = spark.createDataFrame(grid_pd.dropna(subset=["country_name"]), schema)

(df.write
   .format("delta")
   .mode("overwrite")
   .option("delta.autoOptimize.optimizeWrite", "true")
   .saveAsTable(TBL_GRID_MAP))

count = df.count()
print(f"Written {count:,} land grid points → {TBL_GRID_MAP}")
spark.sql(f"OPTIMIZE {TBL_GRID_MAP} ZORDER BY (lat, lon)")
print("ZORDER complete")
