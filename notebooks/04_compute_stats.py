# Databricks notebook source
# MAGIC %md # Step 4 — Compute Country Statistics
# MAGIC Joins GEFS raw data with the grid-country lookup and aggregates
# MAGIC avg / min / max per (country, variable, forecast_hour).

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
from pyspark.sql import functions as F
import time

# COMMAND ----------
# DBTITLE 1,Load source tables — filter to this run only
gefs   = spark.table(TBL_GEFS_RAW).filter(
    (F.col("run_date") == GEFS_DATE) & (F.col("member") == GEFS_MEMBER)
)
grid   = spark.table(TBL_GRID_MAP)   # lat, lon, country_name

print(f"GEFS rows (run_date={GEFS_DATE}, member={GEFS_MEMBER}): {gefs.count():,}")
print(f"Grid-country rows: {grid.count():,}")

# COMMAND ----------
# DBTITLE 1,Spatial join via pre-computed grid lookup
# Round lat/lon to 2 dp to handle floating-point noise before joining
gefs_rounded = gefs.withColumn("lat", F.round("lat", 2)) \
                   .withColumn("lon", F.round("lon", 2))
grid_rounded  = grid.withColumn("lat", F.round("lat", 2)) \
                    .withColumn("lon", F.round("lon", 2))

joined = (
    gefs_rounded
    .join(grid_rounded.select("lat", "lon", "country_name"), on=["lat", "lon"], how="inner")
    .filter(F.col("country_name").isNotNull())
)

# COMMAND ----------
# DBTITLE 1,Aggregate per country / variable / forecast hour
t_start = time.time()

stats = (
    joined
    .groupBy("country_name", "variable", "forecast_hour", "member", "run_date", "run_z")
    .agg(
        F.round(F.avg("value"),   4).alias("avg_value"),
        F.round(F.min("value"),   4).alias("min_value"),
        F.round(F.max("value"),   4).alias("max_value"),
        F.count("value")            .alias("grid_point_count"),
    )
    .orderBy("country_name", "variable", "forecast_hour")
)

table_exists = spark.catalog.tableExists(TBL_COUNTRY_STATS)

if table_exists:
    # Idempotent update: atomic replace of this run_date + member only.
    (stats.write
          .format("delta")
          .mode("overwrite")
          .option("replaceWhere", f"run_date = '{GEFS_DATE}' AND member = '{GEFS_MEMBER}'")
          .saveAsTable(TBL_COUNTRY_STATS))
else:
    # First run: create table. Partition by variable + forecast_hour —
    # matches the gefs_raw partition layout and common query pattern.
    (stats.write
          .format("delta")
          .mode("overwrite")
          .partitionBy("variable", "forecast_hour")
          .option("delta.autoOptimize.optimizeWrite", "true")
          .saveAsTable(TBL_COUNTRY_STATS))

elapsed = time.time() - t_start
run_count = spark.table(TBL_COUNTRY_STATS).filter(
    (F.col("run_date") == GEFS_DATE) & (F.col("member") == GEFS_MEMBER)
).count()
total_count = spark.table(TBL_COUNTRY_STATS).count()
print(f"Stats complete: {run_count:,} rows for this run / {total_count:,} total in {elapsed:.1f}s")

# COMMAND ----------
# DBTITLE 1,Quick sanity check
display(
    spark.table(TBL_COUNTRY_STATS)
         .filter(F.col("variable") == "temperature_2m")
         .filter(F.col("forecast_hour") == 0)
         .orderBy(F.desc("avg_value"))
         .limit(20)
)

# COMMAND ----------
# DBTITLE 1,Coverage summary
print("Countries represented:")
display(
    spark.table(TBL_COUNTRY_STATS)
         .select("country_name").distinct()
         .orderBy("country_name")
)

# COMMAND ----------
# DBTITLE 1,Grant read access — app SP and all workspace users
# Grant USE CATALOG on lg_sandbox to all workspace users so the app SP can query
# (lg_sandbox is a shared sandbox; these grants are intentionally broad for the demo)
_grants = [
    f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `account users`",
    f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{SCHEMA} TO `account users`",
    f"GRANT SELECT ON TABLE {TBL_COUNTRIES} TO `account users`",
    f"GRANT SELECT ON TABLE {TBL_GRID_MAP} TO `account users`",
    f"GRANT SELECT ON TABLE {TBL_GEFS_RAW} TO `account users`",
    f"GRANT SELECT ON TABLE {TBL_COUNTRY_STATS} TO `account users`",
]
for stmt in _grants:
    try:
        spark.sql(stmt)
        print(f"OK: {stmt}")
    except Exception as e:
        print(f"SKIP (already granted or no priv): {e}")
