# Databricks notebook source
# MAGIC %md # GEFS Full Pipeline — End-to-End
# MAGIC Runs all steps in sequence and reports wall-clock times.
# MAGIC This is the **single notebook** to trigger for a timed demo run.

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
import time

pipeline_start = time.time()
timings = {}

# COMMAND ----------
# MAGIC %md ## 1 / 4 — Country Polygons

# COMMAND ----------
t0 = time.time()
# MAGIC %run ./01_ingest_countries
timings["01_countries"] = time.time() - t0
print(f"✓ Countries ingested in {timings['01_countries']:.1f}s")

# COMMAND ----------
# MAGIC %md ## 2 / 4 — Grid-Country Mapping

# COMMAND ----------
t0 = time.time()
# MAGIC %run ./02_build_grid_map
timings["02_grid_map"] = time.time() - t0
print(f"✓ Grid-country map built in {timings['02_grid_map']:.1f}s")

# COMMAND ----------
# MAGIC %md ## 3 / 4 — GEFS GRIB2 Ingestion

# COMMAND ----------
t0 = time.time()
# MAGIC %run ./03_ingest_gefs
timings["03_ingest_gefs"] = time.time() - t0
print(f"✓ GEFS ingested in {timings['03_ingest_gefs']:.1f}s")

# COMMAND ----------
# MAGIC %md ## 4 / 4 — Country Statistics

# COMMAND ----------
t0 = time.time()
# MAGIC %run ./04_compute_stats
timings["04_stats"] = time.time() - t0
print(f"✓ Stats computed in {timings['04_stats']:.1f}s")

# COMMAND ----------
# MAGIC %md ## Summary

# COMMAND ----------
total = time.time() - pipeline_start
print("=" * 50)
print("GEFS Pipeline — End-to-End Timing")
print("=" * 50)
for step, t in timings.items():
    print(f"  {step:<25} {t:>8.1f}s")
print("-" * 50)
print(f"  {'TOTAL':<25} {total:>8.1f}s")
print("=" * 50)
print(f"\nTables written:")
print(f"  {TBL_COUNTRIES}")
print(f"  {TBL_GRID_MAP}")
print(f"  {TBL_GEFS_RAW}")
print(f"  {TBL_COUNTRY_STATS}")

# Row counts
for tbl in [TBL_COUNTRIES, TBL_GRID_MAP, TBL_GEFS_RAW, TBL_COUNTRY_STATS]:
    n = spark.table(tbl).count()
    print(f"  {tbl:<55} {n:>12,} rows")
