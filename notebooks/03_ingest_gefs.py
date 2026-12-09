# Databricks notebook source
# MAGIC %md # Step 3 — Ingest GEFS from UC Volume
# MAGIC Reads Parquet files pre-converted from GRIB2 (see `local_ingest/convert_gefs_local.py`)
# MAGIC and writes to the `gefs_raw` Delta table.
# MAGIC
# MAGIC **Why local pre-conversion?**
# MAGIC GEFS GRIB2 parsing requires `eccodes` (a C library). Serverless compute environments
# MAGIC do not support arbitrary native libraries; cfgrib/eccodes fail with a NumPy ABI error.
# MAGIC The local script runs on any machine with eccodes installed, converts to Parquet,
# MAGIC and uploads to a UC Volume. This notebook then loads those Parquet files at full
# MAGIC Spark parallelism for the downstream processing.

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
# DBTITLE 1,Load Parquet → Delta (gefs_raw)
t_start = time.time()

raw_df = (
    spark.read
         .option("mergeSchema", "true")
         .parquet(VOLUME_PATH)
)
print(f"Schema: {raw_df.dtypes}")
print(f"Partitions before write: {raw_df.rdd.getNumPartitions()}")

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
         .groupBy("variable", "forecast_hour").count()
         .orderBy("variable", "forecast_hour")
)
