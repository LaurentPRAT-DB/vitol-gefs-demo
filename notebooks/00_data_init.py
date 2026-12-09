# Databricks notebook source
# MAGIC %md # Data Init — Download GEFS GRIB2 → UC Volume
# MAGIC Downloads NOAA GEFS GRIB2 files from the public S3 bucket (no credentials required),
# MAGIC parses 7 atmospheric variables with cfgrib, and writes one Parquet file per forecast
# MAGIC hour into the UC Volume `/Volumes/{catalog}/{schema}/gefs_raw_parquet/`.
# MAGIC
# MAGIC **Run once before the pipeline job.**
# MAGIC
# MAGIC This task runs sequentially on the serverless driver. Total time: ~90s for 6 files.

# COMMAND ----------
# Install GRIB2 deps in isolated task environment.
# numpy<2 is already pinned by the environment spec, so the Python restart
# that follows picks up numpy 1.x — eccodes binary wheels are compatible.
# MAGIC %pip install cfgrib==0.9.15.1 eccodes==2.50.0 xarray==2024.11.0 --quiet

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
import requests, os, tempfile, time
import numpy as np
import pandas as pd
import cfgrib

# ── Variable filter map ──────────────────────────────────────────────────────
# (shortName candidates in GEFS pgrb2sp25 files)
_VAR_FILTERS = {
    "temperature_2m":        [{"shortName": "2t",    "typeOfLevel": "heightAboveGround", "level": 2},
                               {"shortName": "TMP",   "typeOfLevel": "heightAboveGround", "level": 2}],
    "wind_u_10m":            [{"shortName": "10u",   "typeOfLevel": "heightAboveGround", "level": 10},
                               {"shortName": "UGRD",  "typeOfLevel": "heightAboveGround", "level": 10}],
    "wind_v_10m":            [{"shortName": "10v",   "typeOfLevel": "heightAboveGround", "level": 10},
                               {"shortName": "VGRD",  "typeOfLevel": "heightAboveGround", "level": 10}],
    "precipitation":         [{"shortName": "tp",    "typeOfLevel": "surface"},
                               {"shortName": "APCP",  "typeOfLevel": "surface"}],
    "relative_humidity_2m":  [{"shortName": "2r",    "typeOfLevel": "heightAboveGround", "level": 2},
                               {"shortName": "RH",    "typeOfLevel": "heightAboveGround", "level": 2}],
    "sea_level_pressure":    [{"shortName": "prmsl", "typeOfLevel": "meanSea"},
                               {"shortName": "PRMSL", "typeOfLevel": "meanSea"}],
    "cape":                  [{"shortName": "cape",  "typeOfLevel": "surface"},
                               {"shortName": "CAPE",  "typeOfLevel": "surface"}],
}

def _try_read_var(filepath, filters_list):
    for filt in filters_list:
        try:
            ds = cfgrib.open_dataset(filepath, filter_by_keys=filt,
                                     backend_kwargs={"errors": "raise"}, indexpath=None)
            for var in ds.data_vars:
                lat = ds.latitude.values.astype(np.float32)
                lon = ds.longitude.values.astype(np.float32)
                vals = ds[var].values.astype(np.float32)
                return lat, lon, vals
        except Exception:
            continue
    return None, None, None

def _parse_grib2(filepath, member, fh):
    rows = []
    for var_name, filters_list in _VAR_FILTERS.items():
        lat, lon, vals = _try_read_var(filepath, filters_list)
        if vals is None:
            print(f"    skip: {var_name} not in file")
            continue
        # lat/lon are 1D coordinates; vals is 2D (nlat, nlon) → meshgrid
        if vals.ndim == 2:
            lat_2d, lon_2d = np.meshgrid(lat, lon, indexing="ij")
            flat_lat = lat_2d.ravel().astype(np.float32)
            flat_lon = lon_2d.ravel().astype(np.float32)
        else:
            flat_lat = lat.ravel().astype(np.float32)
            flat_lon = lon.ravel().astype(np.float32)
        flat_vals = vals.ravel().astype(np.float32)
        n = flat_vals.size
        rows.append(pd.DataFrame({
            "lat":           flat_lat,
            "lon":           flat_lon,
            "variable":      np.full(n, var_name),
            "value":         flat_vals,
            "forecast_hour": np.full(n, fh, dtype=np.int16),
            "member":        np.full(n, member),
            "run_date":      np.full(n, GEFS_DATE),
            "run_z":         np.full(n, GEFS_RUN),
        }))
        print(f"    {var_name}: {n:,} pts")
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()

# COMMAND ----------
# DBTITLE 1,Create UC Volume (idempotent)
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}
""")
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.gefs_raw_parquet
    COMMENT 'GEFS GRIB2 converted to Parquet by 00_data_init'
""")
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/gefs_raw_parquet"
print(f"Volume ready: {VOLUME_PATH}")

# COMMAND ----------
# DBTITLE 1,Download + parse + upload each forecast hour
total_start = time.time()
files_done = []

for fh in FORECAST_HOURS:
    url = f"{GEFS_HTTPS_BASE}/{GEFS_MEMBER}.t{GEFS_RUN}z.pgrb2s.0p25.f{fh:03d}"
    vol_dest = f"{VOLUME_PATH}/{GEFS_MEMBER}_f{fh:03d}.parquet"

    # Skip if already uploaded (idempotent re-runs)
    try:
        dbutils.fs.ls(vol_dest)
        print(f"[f{fh:03d}] already exists — skip")
        files_done.append(fh)
        continue
    except Exception:
        pass

    print(f"\n[f{fh:03d}] Downloading {url}")
    t0 = time.time()

    # Download to driver /tmp
    tmp_grib = f"/tmp/gefs_{GEFS_MEMBER}_f{fh:03d}.grib2"
    tmp_parq = f"/tmp/gefs_{GEFS_MEMBER}_f{fh:03d}.parquet"

    resp = requests.get(url, timeout=180, stream=True)
    resp.raise_for_status()
    with open(tmp_grib, "wb") as f:
        for chunk in resp.iter_content(1 << 20):
            f.write(chunk)
    mb_grib = os.path.getsize(tmp_grib) / (1 << 20)
    print(f"  downloaded {mb_grib:.1f} MB in {time.time()-t0:.1f}s")

    print(f"[f{fh:03d}] Parsing GRIB2…")
    t1 = time.time()
    df = _parse_grib2(tmp_grib, GEFS_MEMBER, fh)
    print(f"  parsed {len(df):,} rows in {time.time()-t1:.1f}s")
    os.remove(tmp_grib)

    print(f"[f{fh:03d}] Writing Parquet to Volume…")
    df.to_parquet(tmp_parq, index=False, engine="pyarrow", compression="snappy")
    mb_parq = os.path.getsize(tmp_parq) / (1 << 20)

    # Copy from driver /tmp to UC Volume via dbutils
    dbutils.fs.cp(f"file://{tmp_parq}", vol_dest)
    os.remove(tmp_parq)
    print(f"  uploaded {mb_parq:.1f} MB → {vol_dest}")
    files_done.append(fh)

elapsed = time.time() - total_start
print(f"\n{'='*50}")
print(f"Data init complete: {len(files_done)}/{len(FORECAST_HOURS)} files in {elapsed:.1f}s")
print(f"Volume: {VOLUME_PATH}")
dbutils.notebook.exit(f"OK: {len(files_done)} files in {elapsed:.1f}s")
