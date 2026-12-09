# Databricks notebook source
# MAGIC %md # Step 3 — Ingest NOAA GEFS GRIB2 Files
# MAGIC Reads GRIB2 files from the public S3 bucket in parallel using Spark.
# MAGIC Each file is one (member, forecast_hour) task.

# COMMAND ----------
# MAGIC %pip install cfgrib==0.9.14.1 eccodes==2.38.3 xarray==2024.11.0 requests==2.32.3 --quiet

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
import cfgrib
import xarray as xr
import numpy as np
import pandas as pd
import tempfile, requests, os, time
from pyspark.sql.types import (
    StructType, StructField, FloatType, StringType, IntegerType, LongType
)
from pyspark.sql import functions as F

# COMMAND ----------
# DBTITLE 1,GRIB2 variable extraction logic

# Map: (output_name) → list of candidate filter dicts to try in order
# GEFS NCEP GRIB2 uses different shortNames than ECMWF; we try both.
_VAR_FILTERS = {
    "temperature_2m":        [
        {"shortName": "2t",   "typeOfLevel": "heightAboveGround", "level": 2},
        {"shortName": "TMP",  "typeOfLevel": "heightAboveGround", "level": 2},
    ],
    "wind_u_10m":            [
        {"shortName": "10u",  "typeOfLevel": "heightAboveGround", "level": 10},
        {"shortName": "UGRD", "typeOfLevel": "heightAboveGround", "level": 10},
    ],
    "wind_v_10m":            [
        {"shortName": "10v",  "typeOfLevel": "heightAboveGround", "level": 10},
        {"shortName": "VGRD", "typeOfLevel": "heightAboveGround", "level": 10},
    ],
    "precipitation":         [
        {"shortName": "tp",   "typeOfLevel": "surface"},
        {"shortName": "APCP", "typeOfLevel": "surface"},
    ],
    "relative_humidity_2m":  [
        {"shortName": "2r",   "typeOfLevel": "heightAboveGround", "level": 2},
        {"shortName": "RH",   "typeOfLevel": "heightAboveGround", "level": 2},
    ],
    "sea_level_pressure":    [
        {"shortName": "prmsl","typeOfLevel": "meanSea"},
        {"shortName": "PRMSL","typeOfLevel": "meanSea"},
    ],
    "solar_radiation":       [
        {"shortName": "dswrf","typeOfLevel": "surface"},
        {"shortName": "DSWRF","typeOfLevel": "surface"},
    ],
    "total_cloud_cover":     [
        {"shortName": "tcc",  "typeOfLevel": "entireAtmosphere"},
        {"shortName": "TCDC", "typeOfLevel": "entireAtmosphere"},
    ],
    "specific_humidity_2m":  [
        {"shortName": "2sh",  "typeOfLevel": "heightAboveGround", "level": 2},
        {"shortName": "SPFH", "typeOfLevel": "heightAboveGround", "level": 2},
        {"shortName": "q",    "typeOfLevel": "heightAboveGround", "level": 2},
    ],
    "cape":                  [
        {"shortName": "cape", "typeOfLevel": "surface"},
        {"shortName": "CAPE", "typeOfLevel": "surface"},
    ],
}

def _try_read_var(filepath, filters_list):
    """Try each filter dict until one opens successfully."""
    for filt in filters_list:
        try:
            ds = cfgrib.open_dataset(
                filepath,
                filter_by_keys=filt,
                backend_kwargs={"errors": "raise"},
                indexpath=None,  # skip .idx file creation
            )
            # Return first data variable found
            for var in ds.data_vars:
                arr = ds[var].values.astype(np.float32)
                lat = ds.latitude.values.astype(np.float32)
                lon = ds.longitude.values.astype(np.float32)
                return lat, lon, arr
        except Exception:
            continue
    return None, None, None


def parse_grib2_file(filepath, member, forecast_hour, run_date, run_z):
    """
    Parse one GRIB2 file → list of (lat, lon, variable, value, forecast_hour, member, run_date, run_z).
    Returns a pandas DataFrame.
    """
    rows = []
    for var_name, filters_list in _VAR_FILTERS.items():
        lat, lon, values = _try_read_var(filepath, filters_list)
        if values is None:
            # Variable not found in this file — skip gracefully
            continue
        flat_lat  = lat.ravel()
        flat_lon  = lon.ravel()
        flat_val  = values.ravel()
        n = len(flat_val)
        rows.append(pd.DataFrame({
            "lat":           flat_lat,
            "lon":           flat_lon,
            "variable":      np.full(n, var_name),
            "value":         flat_val,
            "forecast_hour": np.full(n, forecast_hour, dtype=np.int16),
            "member":        np.full(n, member),
            "run_date":      np.full(n, run_date),
            "run_z":         np.full(n, run_z),
        }))
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()

# COMMAND ----------
# DBTITLE 1,Build file manifest (member × forecast_hour)
file_specs = [
    {
        "member":        GEFS_MEMBER,
        "forecast_hour": fh,
        "run_date":      GEFS_DATE,
        "run_z":         GEFS_RUN,
        "url":           f"{GEFS_HTTPS_BASE}/{GEFS_MEMBER}.t{GEFS_RUN}z.pgrb2s.0p25.f{fh:03d}",
    }
    for fh in FORECAST_HOURS
]
print(f"Files to process: {len(file_specs)}")
for s in file_specs:
    print(f"  {s['url']}")

# COMMAND ----------
# DBTITLE 1,Parallel GRIB2 download & parse via Spark mapPartitions

RAW_SCHEMA = StructType([
    StructField("lat",           FloatType(),   False),
    StructField("lon",           FloatType(),   False),
    StructField("variable",      StringType(),  False),
    StructField("value",         FloatType(),   True),
    StructField("forecast_hour", IntegerType(), False),
    StructField("member",        StringType(),  False),
    StructField("run_date",      StringType(),  False),
    StructField("run_z",         StringType(),  False),
])

def process_partition(specs_iter):
    """
    Each executor receives a batch of file specs.
    Downloads GRIB2 to /tmp, parses, yields rows.
    """
    import requests, tempfile, os
    for spec in specs_iter:
        url = spec["url"]
        member = spec["member"]
        fh = spec["forecast_hour"]
        run_date = spec["run_date"]
        run_z = spec["run_z"]

        t0 = time.time()
        with tempfile.NamedTemporaryFile(suffix=".grib2", delete=False) as tmp:
            tmp_path = tmp.name
        try:
            # Download from NOAA public S3 via HTTPS (no credentials needed)
            resp = requests.get(url, timeout=120, stream=True)
            resp.raise_for_status()
            with open(tmp_path, "wb") as f:
                for chunk in resp.iter_content(1 << 20):
                    f.write(chunk)
            file_mb = os.path.getsize(tmp_path) / (1 << 20)
            df = parse_grib2_file(tmp_path, member, fh, run_date, run_z)
            elapsed = time.time() - t0
            print(f"[{member} f{fh:03d}] {file_mb:.1f} MB, {len(df):,} rows, {elapsed:.1f}s")
            for row in df.itertuples(index=False):
                yield row
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

# Distribute across executors — one spec per partition
specs_rdd = spark.sparkContext.parallelize(
    [{"url": s["url"], "member": s["member"], "forecast_hour": s["forecast_hour"],
      "run_date": s["run_date"], "run_z": s["run_z"]}
     for s in file_specs],
    numSlices=len(file_specs),
)

t_start = time.time()
raw_df = spark.createDataFrame(
    specs_rdd.mapPartitions(process_partition),
    schema=RAW_SCHEMA,
)

# Trigger action + write atomically
(raw_df.write
       .format("delta")
       .mode("overwrite")
       .partitionBy("variable", "forecast_hour")
       .option("delta.autoOptimize.optimizeWrite", "true")
       .saveAsTable(TBL_GEFS_RAW))

elapsed = time.time() - t_start
row_count = spark.table(TBL_GEFS_RAW).count()
print(f"\nIngestion complete: {row_count:,} rows in {elapsed:.1f}s → {TBL_GEFS_RAW}")
print(f"Throughput: {row_count / elapsed:,.0f} rows/s")

# COMMAND ----------
display(spark.table(TBL_GEFS_RAW).groupBy("variable","forecast_hour").count().orderBy("variable","forecast_hour"))
