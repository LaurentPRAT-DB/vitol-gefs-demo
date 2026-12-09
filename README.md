# GEFS Forecast Demo — Vitol

End-to-end NOAA GEFS forecast processing on Databricks.

## What it does

| Step | Notebook | Output table |
|---|---|---|
| 1 | `01_ingest_countries` | `country_polygons` — 250 country polygons (WKT) |
| 2 | `02_build_grid_map` | `grid_country_map` — 0.25° grid point → country |
| 3 | `03_ingest_gefs` | `gefs_raw` — 10 variables × 6 hours × all grid points |
| 4 | `04_compute_stats` | `country_stats` — avg/min/max per country × variable × hour |

**10 variables**: temperature 2m, wind U/V 10m, precipitation, relative humidity, sea-level pressure, solar radiation, total cloud cover, specific humidity, CAPE.

**Data source**: public NOAA GEFS S3 bucket (`noaa-gefs-pds`) — no credentials needed.

## Architecture decisions

| Choice | Decision | Why |
|---|---|---|
| Storage | Delta Lake, partitioned by `variable, forecast_hour` | Columnar push-down for per-variable queries; Z-ORDER on lat/lon for spatial lookups |
| GRIB2 reading | `cfgrib` + `xarray` via Spark `mapPartitions` | One executor per file → full parallelism; cfgrib is the Python standard for GRIB2 |
| Polygon join | Pre-compute `grid_country_map` once, then SQL join | GEFS grid is fixed (0.25°); spatial join runs once; subsequent queries are pure SQL |
| App | Streamlit on Databricks Apps | Fast to build, native Databricks SDK auth, Plotly choropleth |
| Conversational | Databricks Genie over `country_stats` | Zero-infrastructure NL-to-SQL over the results table |

## Setup

### Prerequisites
- Databricks CLI >= 1.18
- Unity Catalog enabled
- SQL Warehouse running

### 1. Deploy

```bash
# authenticate
databricks auth login --host <WORKSPACE_URL> --profile <PROFILE>

# upload init script
databricks workspace import init_scripts/install_gefs_deps.sh \
  /init_scripts/install_gefs_deps.sh --profile <PROFILE>

# deploy bundle
databricks bundle deploy --profile <PROFILE> \
  --var catalog=vitol_demo \
  --var schema=gefs
```

### 2. Run the pipeline

```bash
# run job
databricks bundle run gefs_pipeline --profile <PROFILE>

# or trigger from the app UI
```

### 3. Set up Genie

Open `genie/setup_genie.py` in Databricks and run it. Copy the returned `GENIE_SPACE_ID`.

### 4. Configure app environment

In the Databricks UI, edit the `gefs-explorer` app and add env vars:
- `GENIE_SPACE_ID` = output from step 3
- `PIPELINE_JOB_ID` = job ID from DABs deploy

### 5. Open the app

```bash
databricks apps get gefs-explorer --profile <PROFILE>
# → url field is the app URL
```

## Expected timings (i3.2xlarge, 4 workers)

| Step | Time |
|---|---|
| Country polygons | ~10s |
| Grid-country map | ~90s |
| GEFS ingestion (6 files) | ~3–5 min |
| Country stats | ~30s |
| **Total** | **~6–7 min** |

For the full 41-file run (0–240h every 6h), change `FORECAST_HOURS` in `00_config.py`:
```python
FORECAST_HOURS = list(range(0, 241, 6))
```
Expected ~35–45 min on 6 workers.
