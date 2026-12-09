# Databricks notebook source
# MAGIC %md # Step 3 — Ingest GEFS from UC Volume
# MAGIC Reads Parquet files pre-converted from GRIB2 (see `local_ingest/convert_gefs_local.py`
# MAGIC or `notebooks/00_data_init.py`) and writes to the `gefs_raw` Delta table.
# MAGIC
# MAGIC **Idempotent**: uses Delta `replaceWhere` on `(run_date, member)` so re-running
# MAGIC for the same GEFS date replaces only that date's data while preserving other dates.

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
from pyspark.sql import functions as F
import time

VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/gefs_raw_parquet"

# COMMAND ----------
# DBTITLE 1,Check uploaded Parquet files
files = dbutils.fs.ls(VOLUME_PATH)
print(f"Found {len(files)} Parquet files in {VOLUME_PATH}")
for f in files[:10]:
    print(f"  {f.name}  {f.size:,} bytes")

# COMMAND ----------
# DBTITLE 1,Load Parquet → Delta with replaceWhere (safe update)
t_start = time.time()

raw_df = (
    spark.read
         .option("mergeSchema", "true")
         .parquet(VOLUME_PATH)
)
print(f"Schema: {raw_df.dtypes}")
print(f"Rows to write: {raw_df.count():,}")

# replaceWhere: atomically replaces only rows where run_date + member match.
# - First run (table doesn't exist): creates the table.
# - Re-run with same run_date: replaces that date's data, no duplicates.
# - Different run_date: adds new rows, existing dates untouched.
table_exists = spark.catalog.tableExists(TBL_GEFS_RAW)

if table_exists:
    # Idempotent update: atomic replace of this run_date + member only.
    # replaceWhere on a non-partition column is valid in Delta —
    # no partition schema change, existing dates preserved.
    (raw_df.write
           .format("delta")
           .mode("overwrite")
           .option("replaceWhere", f"run_date = '{GEFS_DATE}' AND member = '{GEFS_MEMBER}'")
           .saveAsTable(TBL_GEFS_RAW))
else:
    # First run: create table. Partition by variable + forecast_hour —
    # aligns with the most common query pattern (filter by variable/hour).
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
display(
    spark.table(TBL_GEFS_RAW)
         .groupBy("run_date", "variable", "forecast_hour").count()
         .orderBy("run_date", "variable", "forecast_hour")
)
