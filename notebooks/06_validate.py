# Databricks notebook source
# MAGIC %md # Pipeline Validation — GEFS Demo
# MAGIC Verifies that all pipeline steps produced correct, complete data.
# MAGIC All checks emit PASS / FAIL / WARN. Exit code: 0 = all pass, 1 = any failure.

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
from pyspark.sql import functions as F
import sys

results = []   # list of (check_name, status, detail)

def check(name, status, detail=""):
    tag = "✅ PASS" if status else "❌ FAIL"
    print(f"{tag}  {name}: {detail}")
    results.append((name, status, detail))

def warn(name, detail):
    print(f"⚠️  WARN  {name}: {detail}")
    results.append((name, "WARN", detail))

# ── 1. Table existence ─────────────────────────────────────────────────────────
print("\n=== 1. Table Existence ===")
for tbl in [TBL_COUNTRIES, TBL_GRID_MAP, TBL_GEFS_RAW, TBL_COUNTRY_STATS]:
    try:
        spark.table(tbl)
        check(f"table_exists:{tbl}", True)
    except Exception as e:
        check(f"table_exists:{tbl}", False, str(e))

# ── 2. Schema checks ─────────────────────────────────────────────────────────
print("\n=== 2. Schema ===")
expected_schemas = {
    TBL_COUNTRIES:     {"country_name", "iso3", "geometry_wkt"},
    TBL_GRID_MAP:      {"lat", "lon", "country_name"},
    TBL_GEFS_RAW:      {"lat", "lon", "variable", "value", "forecast_hour", "member", "run_date"},
    TBL_COUNTRY_STATS: {"country_name", "variable", "forecast_hour", "avg_value", "min_value", "max_value", "grid_point_count"},
}
for tbl, exp_cols in expected_schemas.items():
    try:
        actual = set(spark.table(tbl).columns)
        missing = exp_cols - actual
        check(f"schema:{tbl.split('.')[-1]}", len(missing) == 0,
              f"missing cols: {missing}" if missing else "all columns present")
    except Exception as e:
        check(f"schema:{tbl.split('.')[-1]}", False, str(e))

# ── 3. Row count checks ────────────────────────────────────────────────────────
print("\n=== 3. Row Counts ===")
try:
    n_countries = spark.table(TBL_COUNTRIES).count()
    check("countries_min_200", n_countries >= 200, f"got {n_countries}")
except Exception as e:
    check("countries_min_200", False, str(e))

try:
    n_grid = spark.table(TBL_GRID_MAP).count()
    # ~200k–400k land grid points expected (land fraction ~29% of 1.04M)
    check("grid_map_min_100k", n_grid >= 100_000, f"got {n_grid:,}")
    check("grid_map_max_500k", n_grid <= 500_000, f"got {n_grid:,}")
except Exception as e:
    check("grid_map_range", False, str(e))

try:
    n_raw = spark.table(TBL_GEFS_RAW).filter(
        (F.col("run_date") == GEFS_DATE) & (F.col("member") == GEFS_MEMBER)
    ).count()
    # 7 vars × 6 hours × ~1M grid points; precip absent at f000 → ~6.2M min
    check("gefs_raw_min_5M", n_raw >= 5_000_000,
          f"got {n_raw:,} for run_date={GEFS_DATE}")
except Exception as e:
    check("gefs_raw_min_5M", False, str(e))

try:
    n_stats = spark.table(TBL_COUNTRY_STATS).filter(
        (F.col("run_date") == GEFS_DATE) & (F.col("member") == GEFS_MEMBER)
    ).count()
    # ~200 countries × 7 vars × 6 hours ≈ 8,400 minimum
    check("country_stats_min_1k", n_stats >= 1_000,
          f"got {n_stats:,} for run_date={GEFS_DATE}")
except Exception as e:
    check("country_stats_min_1k", False, str(e))

# ── 4. Variable completeness ──────────────────────────────────────────────────
print("\n=== 4. Variable Completeness ===")
try:
    vars_found = [
        r["variable"] for r in
        spark.table(TBL_COUNTRY_STATS).select("variable").distinct().collect()
    ]
    for v in VAR_NAMES:
        check(f"variable_present:{v}", v in vars_found,
              "found" if v in vars_found else "MISSING")
except Exception as e:
    check("variable_completeness", False, str(e))

# ── 5. Value sanity ranges ────────────────────────────────────────────────────
print("\n=== 5. Value Sanity (avg at forecast_hour=0) ===")
SANITY = {
    "temperature_2m":        (200, 340,   "K"),
    "relative_humidity_2m":  (0,   100,   "%"),
    "sea_level_pressure":    (85000, 108000, "Pa"),
    # precipitation: absent at f000 (accumulated precip starts at f024)
    # skip precipitation sanity check at h=0 to avoid false FAIL
}
try:
    h0 = spark.table(TBL_COUNTRY_STATS).filter(F.col("forecast_hour") == 0)
    for var, (lo, hi, unit) in SANITY.items():
        agg = h0.filter(F.col("variable") == var).agg(
            F.min("avg_value").alias("mn"),
            F.max("avg_value").alias("mx"),
            F.count("*").alias("n"),
        ).first()
        if agg["n"] == 0:
            warn(f"sanity:{var}", "no rows at h=0")
            continue
        mn, mx = float(agg["mn"]), float(agg["mx"])
        ok = lo <= mn and mx <= hi
        check(f"sanity:{var}", ok, f"[{mn:.1f}, {mx:.1f}] {unit} expected [{lo}, {hi}]")
except Exception as e:
    check("sanity_checks", False, str(e))

# ── 6. Geographic coverage ────────────────────────────────────────────────────
print("\n=== 6. Geographic Coverage ===")
try:
    n_covered = (
        spark.table(TBL_COUNTRY_STATS)
             .select("country_name").distinct()
             .count()
    )
    check("countries_covered_min_150", n_covered >= 150, f"got {n_covered} countries in results")
except Exception as e:
    check("countries_covered_min_150", False, str(e))

# Key countries must be present
KEY_COUNTRIES = ["United States of America", "China", "Germany",
                 "Brazil", "Australia", "Russia", "United Kingdom"]
try:
    present = {
        r["country_name"]
        for r in spark.table(TBL_COUNTRY_STATS).select("country_name").distinct().collect()
    }
    for c in KEY_COUNTRIES:
        check(f"key_country:{c}", c in present,
              "found" if c in present else "MISSING")
except Exception as e:
    check("key_countries", False, str(e))

# ── 7. Forecast hour coverage ─────────────────────────────────────────────────
print("\n=== 7. Forecast Hour Coverage ===")
try:
    hours_found = sorted([
        int(r["forecast_hour"])
        for r in spark.table(TBL_COUNTRY_STATS).select("forecast_hour").distinct().collect()
    ])
    check("all_hours_present", hours_found == FORECAST_HOURS,
          f"expected {FORECAST_HOURS}, got {hours_found}")
except Exception as e:
    check("forecast_hours", False, str(e))

# ── 8. Warehouse connectivity (SQL execution test) ────────────────────────────
print("\n=== 8. Warehouse SQL Connectivity ===")
try:
    res = spark.sql(f"SELECT COUNT(*) as n FROM {TBL_COUNTRY_STATS}").first()
    check("warehouse_sql_ok", True, f"query returned {res['n']:,} rows")
except Exception as e:
    check("warehouse_sql_ok", False, str(e))

# ── 9. UC permission check ────────────────────────────────────────────────────
print("\n=== 9. UC Permissions ===")
try:
    grants_df = spark.sql(f"SHOW GRANTS ON TABLE {TBL_COUNTRY_STATS}")
    principals = [r["Principal"] for r in grants_df.collect()]
    has_account_users = any("account users" in str(p).lower() for p in principals)
    check("grant_account_users_on_stats", has_account_users,
          f"principals: {principals[:5]}")
except Exception as e:
    warn("grant_check", f"cannot verify grants: {e}")

# ── Summary ──────────────────────────────────────────────────────────────────
print("\n" + "=" * 60)
failures = [r for r in results if r[1] is False]
warns    = [r for r in results if r[1] == "WARN"]
passes   = [r for r in results if r[1] is True]
print(f"PASS: {len(passes)}  FAIL: {len(failures)}  WARN: {len(warns)}")
if failures:
    print("\nFailed checks:")
    for name, _, detail in failures:
        print(f"  ❌ {name}: {detail}")
print("=" * 60)

if failures:
    raise Exception(f"Validation FAILED: {len(failures)} check(s) failed")
else:
    print("🎉 All checks passed — pipeline is healthy")
    dbutils.notebook.exit("PASS")
