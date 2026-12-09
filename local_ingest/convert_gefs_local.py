#!/usr/bin/env python3
"""
Local GRIB2 → Parquet converter for NOAA GEFS.

Runs on any machine with cfgrib/eccodes installed (e.g. macOS with homebrew eccodes).
Downloads GRIB2 files from NOAA public S3, extracts 10 variables, saves Parquet,
then uploads to a Databricks UC Volume.

Usage:
    pip install cfgrib xarray pandas pyarrow requests databricks-sdk
    # macOS: brew install eccodes
    python convert_gefs_local.py --profile FEVM_SERVERLESS_STABLE
"""

import argparse, os, sys, time, tempfile, shutil
import requests
import numpy as np
import pandas as pd
import cfgrib
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import VolumeType

# ── Config ──────────────────────────────────────────────────────────────────
CATALOG       = "serverless_stable_3n0ihb_catalog"
SCHEMA        = "gefs"
GEFS_DATE     = "20261201"
GEFS_RUN      = "00"
GEFS_MEMBER   = "gec00"
FORECAST_HOURS = [0, 24, 48, 72, 96, 120]

HTTPS_BASE = (
    f"https://noaa-gefs-pds.s3.amazonaws.com"
    f"/gefs.{GEFS_DATE}/{GEFS_RUN}/atmos/pgrb2sp25"
)

# 10 variables: (output_name, candidate_filter_dicts)
VARIABLES = {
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
    "solar_radiation":       [{"shortName": "dswrf", "typeOfLevel": "surface"},
                               {"shortName": "DSWRF", "typeOfLevel": "surface"}],
    "total_cloud_cover":     [{"shortName": "tcc",   "typeOfLevel": "entireAtmosphere"},
                               {"shortName": "TCDC",  "typeOfLevel": "entireAtmosphere"}],
    "specific_humidity_2m":  [{"shortName": "2sh",   "typeOfLevel": "heightAboveGround", "level": 2},
                               {"shortName": "SPFH",  "typeOfLevel": "heightAboveGround", "level": 2},
                               {"shortName": "q",     "typeOfLevel": "heightAboveGround", "level": 2}],
    "cape":                  [{"shortName": "cape",  "typeOfLevel": "surface"},
                               {"shortName": "CAPE",  "typeOfLevel": "surface"}],
}


def download_file(url: str, dest: str, timeout: int = 300) -> float:
    """Download url → dest, return MB/s."""
    t0 = time.time()
    r = requests.get(url, timeout=timeout, stream=True)
    r.raise_for_status()
    size = 0
    with open(dest, "wb") as f:
        for chunk in r.iter_content(1 << 20):
            f.write(chunk)
            size += len(chunk)
    elapsed = time.time() - t0
    return size / (1 << 20)


def try_read_var(filepath: str, filters_list: list):
    """Try each filter dict; return (lat, lon, values) or None."""
    for filt in filters_list:
        try:
            ds = cfgrib.open_dataset(
                filepath,
                filter_by_keys=filt,
                backend_kwargs={"errors": "raise"},
                indexpath=None,
            )
            for var in ds.data_vars:
                return (
                    ds.latitude.values.astype(np.float32),
                    ds.longitude.values.astype(np.float32),
                    ds[var].values.astype(np.float32),
                )
        except Exception:
            continue
    return None, None, None


def parse_grib2(filepath: str, member: str, fh: int) -> pd.DataFrame:
    rows = []
    for var_name, filters_list in VARIABLES.items():
        lat, lon, vals = try_read_var(filepath, filters_list)
        if vals is None:
            print(f"    WARNING: {var_name} not found in file")
            continue
        # lat/lon are 1D coordinate arrays; vals is 2D (nlat, nlon)
        # Build meshgrid so all arrays have the same flat shape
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
        print(f"    {var_name}: {n:,} grid points")
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


def create_volume(profile: str):
    """Create UC Volume if it doesn't exist."""
    w = WorkspaceClient(profile=profile)
    try:
        w.volumes.create(
            catalog_name=CATALOG,
            schema_name=SCHEMA,
            name="gefs_raw_parquet",
            volume_type=VolumeType.MANAGED,
        )
        print("Created UC Volume: gefs_raw_parquet")
    except Exception as e:
        if "already exists" in str(e).lower() or "VOLUME_ALREADY_EXISTS" in str(e):
            print("UC Volume already exists: gefs_raw_parquet")
        else:
            raise


def upload_parquet(profile: str, local_path: str, fh: int, member: str):
    """Upload a Parquet file to the UC Volume."""
    w = WorkspaceClient(profile=profile)
    vol_path = f"/Volumes/{CATALOG}/{SCHEMA}/gefs_raw_parquet/{member}_f{fh:03d}.parquet"
    with open(local_path, "rb") as f:
        w.files.upload(vol_path, f, overwrite=True)
    size_mb = os.path.getsize(local_path) / (1 << 20)
    print(f"  Uploaded → {vol_path}  ({size_mb:.1f} MB)")


def main():
    parser = argparse.ArgumentParser(description="Convert GEFS GRIB2 → Parquet + upload to UC Volume")
    parser.add_argument("--profile", default="FEVM_SERVERLESS_STABLE", help="Databricks profile")
    parser.add_argument("--hours", default=",".join(map(str, FORECAST_HOURS)),
                        help="Comma-separated forecast hours")
    parser.add_argument("--output-dir", default=None, help="Local output directory (default: temp)")
    args = parser.parse_args()

    hours = [int(h) for h in args.hours.split(",")]
    tmpdir = args.output_dir or tempfile.mkdtemp(prefix="gefs_parquet_")
    os.makedirs(tmpdir, exist_ok=True)
    cleanup = args.output_dir is None

    print(f"GEFS converter: {GEFS_DATE}/{GEFS_RUN}z  member={GEFS_MEMBER}")
    print(f"Hours: {hours}")
    print(f"Output: {tmpdir}")
    print(f"Profile: {args.profile}")

    # Create UC Volume
    create_volume(args.profile)

    total_start = time.time()
    for fh in hours:
        url = f"{HTTPS_BASE}/{GEFS_MEMBER}.t{GEFS_RUN}z.pgrb2s.0p25.f{fh:03d}"
        grib_path = os.path.join(tmpdir, f"{GEFS_MEMBER}_f{fh:03d}.grib2")
        parq_path = os.path.join(tmpdir, f"{GEFS_MEMBER}_f{fh:03d}.parquet")

        print(f"\n[f{fh:03d}] Downloading {url}")
        mb = download_file(url, grib_path)
        print(f"  → {mb:.1f} MB")

        print(f"[f{fh:03d}] Parsing GRIB2…")
        t0 = time.time()
        df = parse_grib2(grib_path, GEFS_MEMBER, fh)
        parse_elapsed = time.time() - t0
        print(f"  → {len(df):,} rows in {parse_elapsed:.1f}s")

        print(f"[f{fh:03d}] Saving Parquet…")
        df.to_parquet(parq_path, index=False, engine="pyarrow", compression="snappy")
        parq_mb = os.path.getsize(parq_path) / (1 << 20)
        print(f"  → {parq_mb:.1f} MB")

        print(f"[f{fh:03d}] Uploading to UC Volume…")
        upload_parquet(args.profile, parq_path, fh, GEFS_MEMBER)

        # Remove local GRIB2 to save disk space
        os.remove(grib_path)

    total_elapsed = time.time() - total_start
    print(f"\n{'='*50}")
    print(f"All {len(hours)} files processed in {total_elapsed:.1f}s")
    print(f"Volume path: /Volumes/{CATALOG}/{SCHEMA}/gefs_raw_parquet/")
    print(f"\nNext step: run the Databricks pipeline job to load Parquet → Delta")
    print(f"  databricks bundle run gefs_pipeline --profile {args.profile}")

    if cleanup:
        shutil.rmtree(tmpdir)


if __name__ == "__main__":
    main()
