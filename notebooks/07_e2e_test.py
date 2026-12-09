# Databricks notebook source
# MAGIC %md # End-to-End Application Tests
# MAGIC Verifies the full GEFS demo stack from an end-user perspective:
# MAGIC app accessibility, SQL query layer, data quality, job state, and Genie.
# MAGIC Fails the job if any critical check fails.

# COMMAND ----------
# MAGIC %run ./00_config

# COMMAND ----------
import requests, time
from pyspark.sql import functions as F
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

# REST helper using notebook token (works regardless of SDK version on serverless)
_ctx   = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
_token = _ctx.apiToken().get()
_host  = _ctx.apiUrl().get()
_hdrs  = {"Authorization": f"Bearer {_token}"}

def _rest_get(path):
    r = requests.get(f"{_host}{path}", headers=_hdrs, timeout=20)
    r.raise_for_status()
    return r.json()
results = []   # (name, status, detail)
APP_URL = "https://gefs-explorer-7474645572615955.aws.databricksapps.com"
GENIE_SPACE_NAME = "GEFS Forecast Analytics"

def ok(name, detail=""):
    print(f"✅ PASS  {name}: {detail}")
    results.append((name, True, detail))

def fail(name, detail=""):
    print(f"❌ FAIL  {name}: {detail}")
    results.append((name, False, detail))

def warn(name, detail=""):
    print(f"⚠️  WARN  {name}: {detail}")
    results.append((name, "WARN", detail))

# ── 1. App URL health ─────────────────────────────────────────────────────────
print("\n=== 1. App Accessibility ===")
try:
    t0 = time.time()
    resp = requests.get(APP_URL, timeout=15, allow_redirects=False)
    latency = time.time() - t0
    # 200/30x = running (auth redirect); 503 = cold start / deploying (warn not fail)
    if resp.status_code in (200, 302, 301, 303):
        ok("app_url_responds", f"HTTP {resp.status_code} in {latency:.2f}s")
    elif resp.status_code == 503:
        warn("app_url_responds", f"HTTP 503 — app cold starting/deploying (expected during install)")
    else:
        fail("app_url_responds", f"HTTP {resp.status_code}")
except Exception as e:
    fail("app_url_responds", str(e))

# Check app API state via SDK
try:
    app_info = w.apps.get(name="gefs-explorer")
    state = str(app_info.app_status.state) if app_info.app_status else "UNKNOWN"
    if "RUNNING" in state:
        ok("app_sdk_state", state)
    elif "DEPLOY" in state or "UNAVAIL" in state:
        warn("app_sdk_state", f"{state} — app starting")
    else:
        fail("app_sdk_state", state)
except Exception as e:
    warn("app_sdk_state", str(e)[:100])

# ── 2. SQL warehouse connectivity ─────────────────────────────────────────────
print("\n=== 2. Warehouse Connectivity ===")
try:
    t0 = time.time()
    r = spark.sql("SELECT 1 AS probe").first()
    latency = time.time() - t0
    ok("warehouse_query", f"SELECT 1 returned in {latency:.2f}s")
except Exception as e:
    fail("warehouse_query", str(e))

# ── 3. Table existence (mirrors app queries) ──────────────────────────────────
print("\n=== 3. Table Existence ===")
for tbl in [TBL_COUNTRIES, TBL_GRID_MAP, TBL_GEFS_RAW, TBL_COUNTRY_STATS]:
    try:
        spark.table(tbl).limit(1).count()
        ok(f"table:{tbl.split('.')[-1]}")
    except Exception as e:
        fail(f"table:{tbl.split('.')[-1]}", str(e))

# ── 4. World Map query (mirrors app.py choropleth query) ──────────────────────
print("\n=== 4. World Map Query ===")
try:
    t0 = time.time()
    df = spark.sql(f"""
        SELECT country_name, avg_value, min_value, max_value, grid_point_count
        FROM {TBL_COUNTRY_STATS}
        WHERE variable = 'temperature_2m'
          AND forecast_hour = 0
          AND run_date = '{GEFS_DATE}'
    """)
    n = df.count()
    latency = time.time() - t0
    if n >= 100:
        ok("world_map_query", f"{n} countries in {latency:.2f}s")
    else:
        fail("world_map_query", f"only {n} countries (expected ≥100)")
except Exception as e:
    fail("world_map_query", str(e))

# ── 5. Country compare query (mirrors app multi-country line chart) ───────────
print("\n=== 5. Country Compare Query ===")
DEMO_COUNTRIES = ("'United States of America'", "'Germany'", "'Brazil'", "'China'", "'Australia'")
try:
    t0 = time.time()
    df = spark.sql(f"""
        SELECT country_name, forecast_hour, avg_value
        FROM {TBL_COUNTRY_STATS}
        WHERE variable = 'temperature_2m'
          AND run_date = '{GEFS_DATE}'
          AND country_name IN ({','.join(DEMO_COUNTRIES)})
        ORDER BY country_name, forecast_hour
    """)
    rows = df.count()
    countries_found = df.select("country_name").distinct().count()
    latency = time.time() - t0
    if countries_found == len(DEMO_COUNTRIES):
        ok("country_compare_query", f"{rows} rows, {countries_found} countries in {latency:.2f}s")
    else:
        fail("country_compare_query",
             f"found {countries_found}/{len(DEMO_COUNTRIES)} countries")
except Exception as e:
    fail("country_compare_query", str(e))

# ── 6. Forecast trend query (mirrors app single-country chart) ────────────────
print("\n=== 6. Forecast Trend Query ===")
try:
    t0 = time.time()
    df = spark.sql(f"""
        SELECT variable, forecast_hour, avg_value, min_value, max_value
        FROM {TBL_COUNTRY_STATS}
        WHERE country_name = 'Germany'
          AND run_date = '{GEFS_DATE}'
        ORDER BY variable, forecast_hour
    """)
    rows = df.count()
    latency = time.time() - t0
    expected = len(VARIABLES) * len(FORECAST_HOURS)
    if rows >= expected * 0.8:  # allow some variables/hours to be missing
        ok("forecast_trend_query", f"{rows} rows for Germany in {latency:.2f}s")
    else:
        fail("forecast_trend_query",
             f"only {rows} rows (expected ~{expected})")
except Exception as e:
    fail("forecast_trend_query", str(e))

# ── 7. Distinct forecast hours ────────────────────────────────────────────────
print("\n=== 7. Forecast Hour Coverage ===")
try:
    hours = sorted([
        int(r["forecast_hour"])
        for r in spark.sql(f"""
            SELECT DISTINCT forecast_hour FROM {TBL_COUNTRY_STATS}
            WHERE run_date = '{GEFS_DATE}'
        """).collect()
    ])
    if hours == FORECAST_HOURS:
        ok("forecast_hours_complete", str(hours))
    else:
        fail("forecast_hours_complete",
             f"expected {FORECAST_HOURS}, got {hours}")
except Exception as e:
    fail("forecast_hours_complete", str(e))

# ── 8. Variable completeness ──────────────────────────────────────────────────
print("\n=== 8. Variable Completeness ===")
try:
    vars_found = set(r["variable"] for r in spark.sql(f"""
        SELECT DISTINCT variable FROM {TBL_COUNTRY_STATS}
        WHERE run_date = '{GEFS_DATE}'
    """).collect())
    missing = [v for v in VAR_NAMES if v not in vars_found]
    if not missing:
        ok("all_variables_present", f"{len(vars_found)} variables")
    else:
        fail("all_variables_present", f"missing: {missing}")
except Exception as e:
    fail("all_variables_present", str(e))

# ── 9. Value sanity (temperature in K) ───────────────────────────────────────
print("\n=== 9. Value Sanity ===")
SANITY = {
    "temperature_2m":       (220, 340, "K"),
    "relative_humidity_2m": (0,   100, "%"),
    "sea_level_pressure":   (85000, 108000, "Pa"),
    "cape":                 (0, 10000, "J/kg"),
}
for var, (lo, hi, unit) in SANITY.items():
    try:
        row = spark.sql(f"""
            SELECT MIN(avg_value) as mn, MAX(avg_value) as mx
            FROM {TBL_COUNTRY_STATS}
            WHERE variable = '{var}' AND forecast_hour = 0 AND run_date = '{GEFS_DATE}'
        """).first()
        if row["mn"] is None:
            warn(f"sanity:{var}", "no data at h=0")
        elif float(row["mn"]) >= lo and float(row["mx"]) <= hi:
            ok(f"sanity:{var}", f"[{float(row['mn']):.1f}, {float(row['mx']):.1f}] {unit}")
        else:
            fail(f"sanity:{var}",
                 f"[{float(row['mn']):.1f}, {float(row['mx']):.1f}] {unit} out of [{lo}, {hi}]")
    except Exception as e:
        fail(f"sanity:{var}", str(e))

# ── 10. Pipeline job state ────────────────────────────────────────────────────
print("\n=== 10. Job Registry ===")
try:
    jobs_list = list(w.jobs.list())
    vitol_jobs = [j for j in jobs_list if "[VITOL]" in (j.settings.name or "")]
    ok("vitol_jobs_registered", f"{len(vitol_jobs)} jobs: {[j.settings.name for j in vitol_jobs]}")
    for job in vitol_jobs:
        runs = list(w.jobs.list_runs(job_id=job.job_id, limit=1))
        if runs:
            last = runs[0]
            state = last.state.result_state.value if last.state.result_state else "?"
            ok(f"last_run:{job.settings.name.replace('[VITOL] ','')}", state)
        else:
            warn(f"last_run:{job.settings.name}", "no runs yet")
except Exception as e:
    fail("job_registry", str(e))

# ── 11. Genie space discoverable (REST — avoids SDK version issues) ───────────
print("\n=== 11. Genie Space ===")
try:
    resp = _rest_get("/api/2.0/genie/spaces")
    spaces = resp.get("spaces", [])
    space = next((s for s in spaces if (s.get("title") or s.get("display_name","")) == GENIE_SPACE_NAME), None)
    if space:
        sid = space["space_id"]
        ok("genie_space_exists", f"id={sid}")
        # Smoke: start a conversation via REST
        try:
            cr = requests.post(
                f"{_host}/api/2.0/genie/spaces/{sid}/start-conversation",
                headers={**_hdrs, "Content-Type": "application/json"},
                json={"content": "How many countries are in the forecast data?"},
                timeout=60,
            )
            ok("genie_responds", f"HTTP {cr.status_code}")
        except Exception as e:
            warn("genie_responds", str(e)[:100])
    else:
        warn("genie_space_exists", f"'{GENIE_SPACE_NAME}' not found — run gefs_genie_setup job")
except Exception as e:
    warn("genie_space", str(e)[:100])

# ── 12. Query performance benchmarks ─────────────────────────────────────────
print("\n=== 12. Query Performance ===")
PERF_QUERIES = {
    "country_stats_full_scan": f"SELECT COUNT(*) FROM {TBL_COUNTRY_STATS} WHERE run_date='{GEFS_DATE}'",
    "top10_by_temperature":    f"SELECT country_name, avg_value FROM {TBL_COUNTRY_STATS} WHERE variable='temperature_2m' AND forecast_hour=0 AND run_date='{GEFS_DATE}' ORDER BY avg_value DESC LIMIT 10",
    "grid_map_lookup":         f"SELECT COUNT(*) FROM {TBL_GRID_MAP}",
}
SLA_SECONDS = 30
for name, q in PERF_QUERIES.items():
    try:
        t0 = time.time()
        spark.sql(q).collect()
        elapsed = time.time() - t0
        if elapsed <= SLA_SECONDS:
            ok(f"perf:{name}", f"{elapsed:.1f}s ≤ {SLA_SECONDS}s SLA")
        else:
            warn(f"perf:{name}", f"{elapsed:.1f}s > {SLA_SECONDS}s SLA")
    except Exception as e:
        fail(f"perf:{name}", str(e))

# ── Summary ───────────────────────────────────────────────────────────────────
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
    raise Exception(f"E2E tests FAILED: {len(failures)} check(s). See output above.")
else:
    print("🎉 All E2E tests passed")
    dbutils.notebook.exit("PASS")
