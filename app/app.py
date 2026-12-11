"""GEFS Forecast Explorer — Flask app for Databricks Apps (no WebSocket)."""

import os, json, time, logging, traceback, sys
from logging.handlers import RotatingFileHandler
from flask import Flask, jsonify, render_template_string, request, g, Response
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState

# ── Config ──────────────────────────────────────────────────────────────────
CATALOG          = os.getenv("CATALOG", "serverless_stable_3n0ihb_catalog")
SCHEMA           = os.getenv("SCHEMA", "gefs")
WAREHOUSE_ID     = os.getenv("SQL_WAREHOUSE_ID", "b868e84cedeb4262")
PIPELINE_JOB_ID  = int(os.getenv("PIPELINE_JOB_ID", "0"))
DATA_INIT_JOB_ID = int(os.getenv("DATA_INIT_JOB_ID", "0"))
GENIE_SPACE_NAME = "GEFS Forecast Analytics"
CUSTOMER_NAME    = os.getenv("CUSTOMER_NAME", "ACME")
CUSTOMER_LOGO_URL= os.getenv("CUSTOMER_LOGO_URL", "")  # URL to customer logo image
GENIE_SPACE_ID   = (os.getenv("DATABRICKS_GENIE_SPACE_ID")
                    or os.getenv("GENIE_SPACE_ID", "01f1f3d93bb114d6b9e6b32aabdb42c3"))

TBL_STATS  = f"{CATALOG}.{SCHEMA}.country_stats"
LOG_PATH   = "/tmp/gefs_app.log"
LOG_VOLUME = f"/Volumes/{CATALOG}/{SCHEMA}/gefs_raw_parquet/app_debug.log"

# ── Logging: stdout + rotating file ───────────────────────────────────────
_fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
_sh  = logging.StreamHandler(sys.stdout)
_sh.setFormatter(_fmt)
_fh  = RotatingFileHandler(LOG_PATH, maxBytes=5_000_000, backupCount=2)
_fh.setFormatter(_fmt)
logging.basicConfig(level=logging.DEBUG, handlers=[_sh, _fh])
logger = logging.getLogger(__name__)

# ── Startup diagnostics ────────────────────────────────────────────────────
logger.info("=" * 60)
logger.info("GEFS app starting up")
logger.info(f"Python {sys.version}")
logger.info(f"PORT={os.getenv('PORT')} CATALOG={CATALOG} SCHEMA={SCHEMA}")
logger.info(f"WAREHOUSE_ID={WAREHOUSE_ID}")
logger.info(f"PIPELINE_JOB_ID={PIPELINE_JOB_ID} DATA_INIT_JOB_ID={DATA_INIT_JOB_ID}")
logger.info(f"DATABRICKS_HOST={os.getenv('DATABRICKS_HOST','(not set)')[:40]}")
logger.info(f"DATABRICKS_TOKEN={'(set)' if os.getenv('DATABRICKS_TOKEN') else '(not set)'}")
logger.info("=" * 60)

app = Flask(__name__)

# ── Request logging hooks ─────────────────────────────────────────────────
@app.before_request
def log_request_start():
    g.t0 = time.time()
    logger.info(f"REQ  {request.method} {request.path} from={request.remote_addr} ua={request.user_agent.string[:40]}")

@app.after_request
def log_request_end(response):
    elapsed = (time.time() - g.get("t0", time.time())) * 1000
    logger.info(f"RESP {request.method} {request.path} → {response.status_code} ({elapsed:.0f}ms)")
    return response

@app.errorhandler(Exception)
def handle_exception(e):
    tb = traceback.format_exc()
    logger.error(f"UNHANDLED EXCEPTION: {e}\n{tb}")
    return jsonify({"error": str(e), "traceback": tb}), 500

# ── SDK (lazy) ────────────────────────────────────────────────────────────
_w = None
def w():
    global _w
    if _w is None:
        logger.info("Initialising WorkspaceClient...")
        _w = WorkspaceClient()
        logger.info("WorkspaceClient ready")
    return _w

def sql(query: str, limit: int = 500) -> list[dict]:
    logger.debug(f"SQL: {query[:100]}")
    result = w().statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID,
        statement=query,
        wait_timeout="50s",
    )
    if result.result and result.result.data_array:
        cols = [c.name for c in result.manifest.schema.columns]
        return [dict(zip(cols, row)) for row in result.result.data_array[:limit]]
    return []

# ── Routes ────────────────────────────────────────────────────────────────

def _flush_log_to_volume():
    """Copy /tmp log to UC Volume — called on demand and by background thread."""
    try:
        if os.path.exists(LOG_PATH):
            with open(LOG_PATH) as f:
                content = f.read()
            with open(LOG_VOLUME, "w") as vf:
                vf.write(content)
            return True
    except Exception as e:
        logger.warning(f"Volume log flush failed: {e}")
    return False

def _start_log_flush_thread():
    """Background thread: flush log to Volume every 30s."""
    import threading
    def _loop():
        while True:
            time.sleep(30)
            _flush_log_to_volume()
    t = threading.Thread(target=_loop, daemon=True, name="log-flush")
    t.start()
    logger.info("Background log-flush thread started")

_start_log_flush_thread()

@app.route("/health")
def health():
    return jsonify({"status": "ok", "time": time.time(), "app": "gefs-explorer"})

@app.route("/debug/logs")
def debug_logs():
    """Return last 200 log lines — readable from Claude Code via app URL."""
    _flush_log_to_volume()
    try:
        path = LOG_PATH if os.path.exists(LOG_PATH) else LOG_VOLUME
        if os.path.exists(path):
            with open(path) as f:
                lines = f.readlines()[-200:]
            return "<pre style='font-size:12px'>" + "".join(lines) + "</pre>"
    except Exception as e:
        return jsonify({"error": str(e)})
    return jsonify({"message": "no log file yet"})

@app.route("/debug/env")
def debug_env():
    """Return non-sensitive env vars for debugging configuration."""
    safe_keys = ["CATALOG", "SCHEMA", "SQL_WAREHOUSE_ID", "PIPELINE_JOB_ID",
                 "DATA_INIT_JOB_ID", "PORT", "DATABRICKS_HOST", "HOME",
                 "PYTHONPATH", "PWD", "USER", "HOSTNAME"]
    return jsonify({k: os.getenv(k, "(not set)") for k in safe_keys} | {
        "DATABRICKS_TOKEN": "(set)" if os.getenv("DATABRICKS_TOKEN") else "(not set)",
        "DATABRICKS_CLIENT_SECRET": "(set)" if os.getenv("DATABRICKS_CLIENT_SECRET") else "(not set)",
        "python_version": sys.version,
        "log_path": LOG_PATH,
        "log_volume": LOG_VOLUME,
    })

@app.route("/debug/sql-test")
def debug_sql_test():
    """Test SQL warehouse connectivity — returns query time and row count."""
    t0 = time.time()
    try:
        rows = sql(f"SELECT COUNT(*) as n FROM {TBL_STATS} LIMIT 1", limit=1)
        elapsed = time.time() - t0
        return jsonify({"status": "ok", "rows": rows, "elapsed_s": round(elapsed, 2),
                        "warehouse_id": WAREHOUSE_ID, "table": TBL_STATS})
    except Exception as e:
        return jsonify({"status": "error", "error": str(e),
                        "traceback": traceback.format_exc()}), 500

@app.route("/debug/sdk-test")
def debug_sdk_test():
    """Test WorkspaceClient initialization and basic API call."""
    t0 = time.time()
    try:
        client = w()
        me = client.current_user.me()
        elapsed = time.time() - t0
        return jsonify({"status": "ok", "user": me.user_name,
                        "elapsed_s": round(elapsed, 2),
                        "host": client.config.host})
    except Exception as e:
        return jsonify({"status": "error", "error": str(e),
                        "traceback": traceback.format_exc()}), 500

@app.route("/debug/flush")
def debug_flush():
    """Force-flush the log file to UC Volume and return confirmation."""
    ok = _flush_log_to_volume()
    return jsonify({"flushed": ok, "log_path": LOG_PATH, "volume_path": LOG_VOLUME})

@app.route("/api/stats")
def api_stats():
    variable = request.args.get("variable", "temperature_2m")
    hour = request.args.get("hour", "0")
    gefs_date = request.args.get("date", "20261201")
    try:
        rows = sql(f"""
            SELECT country_name, avg_value, min_value, max_value
            FROM {TBL_STATS}
            WHERE variable = '{variable}'
              AND forecast_hour = {hour}
              AND run_date = '{gefs_date}'
            ORDER BY avg_value DESC
            LIMIT 250
        """)
        return jsonify(rows)
    except Exception as e:
        logger.error(traceback.format_exc())
        return jsonify({"error": str(e)}), 500

@app.route("/api/variables")
def api_variables():
    try:
        rows = sql(f"SELECT DISTINCT variable FROM {TBL_STATS} ORDER BY variable")
        return jsonify([r["variable"] for r in rows])
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/hours")
def api_hours():
    try:
        rows = sql(f"SELECT DISTINCT forecast_hour FROM {TBL_STATS} ORDER BY forecast_hour")
        return jsonify([int(r["forecast_hour"]) for r in rows])
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/trigger-pipeline", methods=["POST"])
def trigger_pipeline():
    if PIPELINE_JOB_ID == 0:
        return jsonify({"error": "PIPELINE_JOB_ID not configured"}), 400
    try:
        run = w().jobs.run_now(job_id=PIPELINE_JOB_ID)
        return jsonify({"run_id": run.run_id})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/job-status/<int:run_id>")
def job_status(run_id):
    try:
        run = w().jobs.get_run(run_id=run_id)
        state = run.state
        return jsonify({
            "state": state.life_cycle_state.value if state.life_cycle_state else "UNKNOWN",
            "result": state.result_state.value if state.result_state else None,
            "message": state.state_message,
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/admin")
def api_admin():
    """Return job run history + cost summary for admin tab."""
    try:
        jobs_info = []
        for jid, label in [
            (PIPELINE_JOB_ID, "GEFS Forecast Pipeline"),
            (DATA_INIT_JOB_ID, "GEFS Data Init"),
        ]:
            if jid == 0:
                continue
            try:
                runs = w().jobs.list_runs(job_id=jid, limit=1)
                run = next(iter(runs), None)
                if run:
                    s = run.state
                    duration_s = None
                    if run.start_time and run.end_time:
                        duration_s = (run.end_time - run.start_time) // 1000
                    jobs_info.append({
                        "label": label,
                        "job_id": jid,
                        "run_id": run.run_id,
                        "state": s.life_cycle_state.value if s and s.life_cycle_state else "UNKNOWN",
                        "result": s.result_state.value if s and s.result_state else None,
                        "start_time": run.start_time,
                        "duration_s": duration_s,
                    })
            except Exception:
                pass

        # Cost: last 7 days DBU usage for this workspace
        cost_rows = []
        try:
            cost_rows = sql("""
                SELECT sku_name,
                       ROUND(SUM(usage_quantity), 2) AS dbus
                FROM system.billing.usage
                WHERE workspace_id = current_user()
                   OR 1=1
                GROUP BY sku_name
                ORDER BY dbus DESC
                LIMIT 1
            """)
            # Simpler: just get DBU count from job_run_time table
            cost_rows = sql(f"""
                SELECT
                    'Serverless Jobs' AS sku,
                    COUNT(*) AS runs,
                    ROUND(SUM(execution_duration)/1000.0/60,1) AS compute_minutes
                FROM system.lakeflow.job_run_timeline
                WHERE workspace_id IS NOT NULL
                  AND period_start_time >= current_date - 7
                LIMIT 1
            """)
        except Exception as ce:
            cost_rows = [{"note": str(ce)[:120]}]

        return jsonify({"jobs": jobs_info, "cost": cost_rows})
    except Exception as e:
        logger.error(traceback.format_exc())
        return jsonify({"error": str(e)}), 500

_SCHEMA_HINT = f"""
Tables in {CATALOG}.{SCHEMA}:
- country_stats(country_name STRING, variable STRING, avg_value DOUBLE, min_value DOUBLE, max_value DOUBLE, run_date DATE, member STRING, forecast_hour INT)
  variables: temperature_2m, wind_u_10m, wind_v_10m, total_precipitation, relative_humidity_2m, sea_level_pressure, cape
- country_polygons(country_name STRING, iso_a3 STRING, geometry STRING)
Use only these tables. Return ONLY a SQL SELECT statement, nothing else.
""".strip()

@app.route("/api/genie/ask", methods=["POST"])
def genie_ask():
    body     = request.json or {}
    question = body.get("question", "")
    if not question:
        return jsonify({"error": "question required"}), 400
    genie_url = f"https://{os.getenv('DATABRICKS_HOST','').lstrip('https://')}/genie/rooms/{GENIE_SPACE_ID}"
    try:
        # Step 1: generate SQL via ai_query (uses SP token through SDK — works)
        gen_sql = (
            f"SELECT ai_query('databricks-meta-llama-3-3-70b-instruct',"
            f" 'Schema:\\n{_SCHEMA_HINT}\\n\\nQuestion: {question.replace(chr(39), chr(39)+chr(39))}"
            f"\\n\\nReturn ONLY a SQL SELECT, no explanation.') AS sql_text"
        )
        logger.info(f"Genie text2sql: {question[:80]}")
        gen_result = w().statement_execution.execute_statement(
            statement=gen_sql, warehouse_id=WAREHOUSE_ID, wait_timeout="30s"
        )
        raw_sql = None
        if gen_result.result and gen_result.result.data_array:
            raw_sql = gen_result.result.data_array[0][0].strip()
            # strip markdown fences if present
            if raw_sql.startswith("```"):
                raw_sql = "\n".join(
                    l for l in raw_sql.splitlines()
                    if not l.startswith("```")
                ).strip()
        logger.info(f"Generated SQL: {(raw_sql or '')[:200]}")

        if not raw_sql or not raw_sql.upper().startswith("SELECT"):
            return jsonify({
                "answer": raw_sql or "Could not generate SQL for that question.",
                "genie_url": genie_url
            })

        # Step 2: execute generated SQL — prefix with catalog.schema
        qualified = raw_sql.replace(
            "FROM country_stats", f"FROM {CATALOG}.{SCHEMA}.country_stats"
        ).replace(
            "FROM country_polygons", f"FROM {CATALOG}.{SCHEMA}.country_polygons"
        )
        exec_result = w().statement_execution.execute_statement(
            statement=qualified, warehouse_id=WAREHOUSE_ID, wait_timeout="50s"
        )
        rows, cols = [], []
        if exec_result.manifest and exec_result.manifest.schema:
            cols = [c.name for c in exec_result.manifest.schema.columns]
        if exec_result.result and exec_result.result.data_array:
            rows = exec_result.result.data_array[:50]

        # Format as markdown table
        if cols and rows:
            header = "| " + " | ".join(cols) + " |"
            sep    = "| " + " | ".join("---" for _ in cols) + " |"
            body_rows = [("| " + " | ".join(str(v) for v in r) + " |") for r in rows]
            answer = "\n".join([header, sep] + body_rows)
            if len(exec_result.result.data_array) > 50:
                answer += f"\n\n*Showing 50 of {len(exec_result.result.data_array)} rows*"
        else:
            answer = "Query returned no results."

        return jsonify({"answer": answer, "sql": qualified, "genie_url": genie_url})

    except Exception as e:
        logger.error(traceback.format_exc())
        return jsonify({"error": str(e), "genie_url": genie_url}), 500

# ── Main page ─────────────────────────────────────────────────────────────
HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>GEFS Forecast Analytics · {customer_name}</title>
<script src="https://cdn.plot.ly/plotly-2.27.0.min.js"></script>
<style>
*{box-sizing:border-box;margin:0;padding:0}
:root{
  --bg:#070c18;--surface:#0d1424;--surface2:#111d30;--border:#1e2d45;
  --accent:#3b82f6;--accent-glow:rgba(59,130,246,.15);
  --green:#10b981;--amber:#f59e0b;--red:#ef4444;
  --text:#e2e8f0;--muted:#64748b;--faint:#1e293b;
}
body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',system-ui,sans-serif;
  background:var(--bg);color:var(--text);min-height:100vh;line-height:1.5;}

/* ── HEADER ── */
header{
  background:linear-gradient(135deg,#0a1628 0%,#0d1e3a 100%);
  border-bottom:1px solid var(--border);
  padding:0 28px;height:64px;display:flex;align-items:center;gap:16px;
  position:sticky;top:0;z-index:100;
}
.logo{width:32px;height:32px;background:var(--accent);border-radius:8px;
  display:flex;align-items:center;justify-content:center;font-size:17px;flex-shrink:0;}
.hdr-text h1{font-size:16px;font-weight:700;letter-spacing:-.3px;color:#f1f5f9;}
.hdr-text p{font-size:11px;color:var(--muted);margin-top:1px;}
.hdr-right{margin-left:auto;display:flex;align-items:center;gap:12px;}
.badge{background:var(--faint);border:1px solid var(--border);border-radius:20px;
  padding:4px 12px;font-size:11px;color:var(--muted);display:flex;align-items:center;gap:5px;}
.badge b{color:var(--accent);}
.live-dot{width:7px;height:7px;border-radius:50%;background:var(--green);
  box-shadow:0 0 6px var(--green);animation:pulse 2s infinite;}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.4}}

/* ── STATS BAR ── */
.stats-bar{
  display:grid;grid-template-columns:repeat(4,1fr);gap:12px;
  padding:16px 28px;border-bottom:1px solid var(--border);
  background:var(--surface);
}
.stat-card{
  background:var(--surface2);border:1px solid var(--border);border-radius:10px;
  padding:12px 16px;display:flex;align-items:center;gap:12px;
}
.stat-icon{width:36px;height:36px;border-radius:8px;display:flex;align-items:center;
  justify-content:center;font-size:17px;flex-shrink:0;}
.stat-icon.blue{background:rgba(59,130,246,.12);}
.stat-icon.green{background:rgba(16,185,129,.12);}
.stat-icon.amber{background:rgba(245,158,11,.12);}
.stat-icon.purple{background:rgba(139,92,246,.12);}
.stat-val{font-size:20px;font-weight:700;color:var(--text);line-height:1;}
.stat-lbl{font-size:11px;color:var(--muted);margin-top:2px;}

/* ── NAV ── */
nav{
  background:var(--surface);border-bottom:1px solid var(--border);
  padding:0 28px;display:flex;gap:4px;
}
nav button{
  background:none;border:none;border-bottom:2px solid transparent;
  color:var(--muted);padding:14px 16px;cursor:pointer;font-size:13px;font-weight:500;
  display:flex;align-items:center;gap:7px;transition:color .15s;white-space:nowrap;
}
nav button:hover{color:var(--text);}
nav button.active{color:var(--accent);border-bottom-color:var(--accent);}
.nav-icon{font-size:14px;}

/* ── TABS ── */
.tab{display:none;padding:24px 28px;} .tab.active{display:block;}

/* ── CARDS ── */
.card{
  background:var(--surface);border:1px solid var(--border);border-radius:12px;
  padding:20px;margin-bottom:16px;
}
.card-header{
  display:flex;align-items:center;justify-content:space-between;
  margin-bottom:16px;padding-bottom:12px;border-bottom:1px solid var(--border);
}
.card-title{font-size:14px;font-weight:600;color:var(--text);}
.card-sub{font-size:12px;color:var(--muted);margin-top:2px;}

/* ── CONTROLS ── */
.controls{display:flex;gap:12px;align-items:center;flex-wrap:wrap;margin-bottom:0;}
.ctrl-group{display:flex;flex-direction:column;gap:4px;}
.ctrl-group label{font-size:11px;color:var(--muted);font-weight:500;text-transform:uppercase;letter-spacing:.5px;}
select,input[type=text]{
  background:var(--surface2);border:1px solid var(--border);color:var(--text);
  padding:8px 12px;border-radius:8px;font-size:13px;min-width:160px;
  transition:border-color .15s;outline:none;
}
select:focus,input[type=text]:focus{border-color:var(--accent);}
select:hover,input[type=text]:hover{border-color:#2d4a6e;}

/* ── BUTTONS ── */
.btn{
  background:var(--accent);color:#fff;border:none;padding:9px 18px;
  border-radius:8px;cursor:pointer;font-size:13px;font-weight:600;
  display:inline-flex;align-items:center;gap:6px;transition:all .15s;
  text-decoration:none;
}
.btn:hover{background:#2563eb;box-shadow:0 0 16px var(--accent-glow);}
.btn-sec{background:var(--surface2);color:var(--text);border:1px solid var(--border);}
.btn-sec:hover{background:var(--faint);}
.btn-ghost{background:transparent;color:var(--accent);border:1px solid var(--accent);padding:7px 14px;}
.btn-ghost:hover{background:var(--accent-glow);}

/* ── STATUS ── */
.status-pill{padding:6px 12px;border-radius:20px;font-size:12px;font-weight:600;}
.ok{background:rgba(16,185,129,.12);color:var(--green);border:1px solid rgba(16,185,129,.25);}
.err{background:rgba(239,68,68,.12);color:var(--red);border:1px solid rgba(239,68,68,.25);}

/* ── CHAT ── */
.chat-wrap{display:flex;flex-direction:column;height:calc(100vh - 340px);min-height:400px;}
.chat-msgs{
  flex:1;overflow-y:auto;padding:16px;
  background:var(--surface2);border:1px solid var(--border);border-radius:12px 12px 0 0;
  display:flex;flex-direction:column;gap:12px;
}
.chat-msgs::-webkit-scrollbar{width:4px;}
.chat-msgs::-webkit-scrollbar-track{background:transparent;}
.chat-msgs::-webkit-scrollbar-thumb{background:var(--border);border-radius:2px;}
.msg-user{align-self:flex-end;max-width:72%;}
.msg-bot{align-self:flex-start;max-width:88%;}
.bubble{
  padding:10px 14px;border-radius:12px;font-size:13px;line-height:1.6;word-break:break-word;
}
.msg-user .bubble{background:var(--accent);color:#fff;border-radius:12px 12px 2px 12px;}
.msg-bot .bubble{
  background:var(--surface);border:1px solid var(--border);
  border-radius:12px 12px 12px 2px;color:var(--text);
}
.typing-dots span{display:inline-block;width:5px;height:5px;border-radius:50%;
  background:var(--muted);animation:dot .9s infinite;margin:0 2px;}
.typing-dots span:nth-child(2){animation-delay:.2s;}
.typing-dots span:nth-child(3){animation-delay:.4s;}
@keyframes dot{0%,100%{opacity:.3;transform:scale(.8)}50%{opacity:1;transform:scale(1)}}
.chat-bar{
  display:flex;gap:8px;padding:12px;
  background:var(--surface);border:1px solid var(--border);border-top:none;border-radius:0 0 12px 12px;
}
.chat-bar input{flex:1;background:var(--surface2);border:1px solid var(--border);color:var(--text);
  padding:10px 14px;border-radius:8px;font-size:13px;outline:none;}
.chat-bar input:focus{border-color:var(--accent);}
.chat-samples{
  display:flex;gap:8px;flex-wrap:wrap;margin-top:12px;
}
.sample-chip{
  background:var(--surface2);border:1px solid var(--border);color:var(--muted);
  padding:5px 12px;border-radius:20px;font-size:12px;cursor:pointer;transition:all .15s;
}
.sample-chip:hover{border-color:var(--accent);color:var(--accent);}

/* ── TABLES (AI results) ── */
.result-table{width:100%;border-collapse:collapse;font-size:12px;margin-top:4px;}
.result-table th{
  background:var(--faint);color:var(--muted);font-weight:600;text-align:left;
  padding:7px 10px;border-bottom:1px solid var(--border);font-size:11px;text-transform:uppercase;letter-spacing:.4px;
}
.result-table td{padding:7px 10px;border-bottom:1px solid var(--border);color:var(--text);}
.result-table tr:last-child td{border-bottom:none;}
.result-table tr:hover td{background:var(--surface2);}

/* ── PRE / LOG ── */
pre{background:var(--surface2);border:1px solid var(--border);padding:16px;
  border-radius:10px;font-size:11.5px;overflow-x:auto;color:#94a3b8;line-height:1.7;}

/* ── PIPELINE ── */
.pipeline-actions{display:flex;align-items:center;gap:12px;flex-wrap:wrap;}
.pipeline-info{
  font-size:12px;color:var(--muted);margin-top:16px;
  display:grid;grid-template-columns:repeat(2,1fr);gap:8px;
}
.info-row{display:flex;justify-content:space-between;padding:6px 0;
  border-bottom:1px solid var(--border);}
.info-row:last-child{border-bottom:none;}
.info-key{color:var(--muted);}
.info-val{color:var(--text);font-weight:500;}

/* ── GENIE LINK ── */
.genie-banner{
  background:linear-gradient(135deg,rgba(59,130,246,.08),rgba(139,92,246,.08));
  border:1px solid rgba(59,130,246,.2);border-radius:10px;
  padding:12px 16px;margin-bottom:16px;
  display:flex;align-items:center;gap:12px;
}
.genie-banner-text{font-size:13px;color:var(--muted);}
.genie-banner-text strong{color:var(--text);}
</style>
</head>
<body>

<header>
  {customer_logo_html}
  <div class="hdr-text">
    <h1>GEFS Forecast Analytics</h1>
    <p>NOAA Global Ensemble Forecast System · {customer_name} Demo</p>
  </div>
  <div class="hdr-right">
    <div class="badge"><span class="live-dot"></span> <b>Live</b> FEVM · Databricks</div>
    <div class="badge">📅 Run: 2026-12-01 00z</div>
  </div>
</header>

<div class="stats-bar" id="statsBar">
  <div class="stat-card">
    <div class="stat-icon blue">🌐</div>
    <div><div class="stat-val" id="kpi-countries">—</div><div class="stat-lbl">Countries Covered</div></div>
  </div>
  <div class="stat-card">
    <div class="stat-icon green">🌡</div>
    <div><div class="stat-val">7</div><div class="stat-lbl">Atmospheric Variables</div></div>
  </div>
  <div class="stat-card">
    <div class="stat-icon amber">⏱</div>
    <div><div class="stat-val">120h</div><div class="stat-lbl">Forecast Horizon</div></div>
  </div>
  <div class="stat-card">
    <div class="stat-icon purple">🎲</div>
    <div><div class="stat-val" id="kpi-rows">—</div><div class="stat-lbl">Data Points Processed</div></div>
  </div>
</div>

<nav>
  <button class="active" onclick="show('map',this)"><span class="nav-icon">🗺</span> World Map</button>
  <button onclick="show('trend',this)"><span class="nav-icon">📈</span> Forecast Trend</button>
  <button onclick="show('genie',this)"><span class="nav-icon">🤖</span> Ask AI</button>
  <button onclick="show('admin',this)" style="margin-left:auto;font-size:12px;opacity:.6;"><span class="nav-icon">⚙</span> Admin</button>
</nav>

<!-- WORLD MAP TAB -->
<div id="map" class="tab active">
  <div class="card">
    <div class="card-header">
      <div>
        <div class="card-title">Global Forecast Map</div>
        <div class="card-sub">Average value per country · select variable and forecast hour</div>
      </div>
      <div class="controls">
        <div class="ctrl-group">
          <label>Variable</label>
          <select id="mapVar" onchange="loadMap()"></select>
        </div>
        <div class="ctrl-group">
          <label>Forecast Hour</label>
          <select id="mapHour" onchange="loadMap()"></select>
        </div>
      </div>
    </div>
    <div id="mapChart" style="height:520px;border-radius:8px;overflow:hidden;"></div>
  </div>
</div>

<!-- FORECAST TREND TAB -->
<div id="trend" class="tab">
  <div class="card">
    <div class="card-header">
      <div>
        <div class="card-title">Forecast Trend — Country Profile</div>
        <div class="card-sub">Min / avg / max band across the 5-day ensemble horizon</div>
      </div>
      <div class="controls">
        <div class="ctrl-group">
          <label>Country</label>
          <select id="trendCountry" onchange="loadTrend()"></select>
        </div>
        <div class="ctrl-group">
          <label>Variable</label>
          <select id="trendVar" onchange="loadTrend()"></select>
        </div>
      </div>
    </div>
    <div id="trendChart" style="height:420px;border-radius:8px;overflow:hidden;"></div>
  </div>
</div>

<!-- GENIE TAB -->
<div id="genie" class="tab">
  <div style="max-width:800px;margin:0 auto;">
    <div class="genie-banner">
      <span style="font-size:22px">🤖</span>
      <div class="genie-banner-text">
        <strong>AI-Powered Data Query</strong> — Ask questions in plain English. Powered by Llama 3.3 70B + Databricks SQL.<br>
        Or <a href="https://fevm-serverless-stable-3n0ihb.cloud.databricks.com/genie/rooms/01f1f3d93bb114d6b9e6b32aabdb42c3"
              target="_blank" style="color:var(--accent)">open the full Genie Space ↗</a> for the native conversational interface.
      </div>
    </div>
    <div class="chat-wrap">
      <div class="chat-msgs" id="chatBox">
        <div class="msg-bot"><div class="bubble">👋 Ask me anything about the GEFS forecast data. I'll generate and run SQL to answer your question.<br><br>Try: <em>"Which 10 countries have the highest average CAPE?"</em></div></div>
      </div>
      <div class="chat-bar">
        <input id="chatInput" placeholder="e.g. Which countries have CAPE above 500 J/kg?" onkeydown="if(event.key==='Enter')sendMsg()">
        <button class="btn" onclick="sendMsg()">Send</button>
        <button class="btn btn-sec" onclick="clearChat()">Clear</button>
      </div>
    </div>
    <div class="chat-samples" id="samples">
      <span class="sample-chip" onclick="askSample(this)">Top 10 countries by temperature</span>
      <span class="sample-chip" onclick="askSample(this)">Countries with CAPE above 500</span>
      <span class="sample-chip" onclick="askSample(this)">Germany precipitation forecast</span>
      <span class="sample-chip" onclick="askSample(this)">Highest wind speed countries</span>
    </div>
  </div>
</div>

<!-- ADMIN TAB -->
<div id="admin" class="tab">
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:16px;align-items:start;">

    <div class="card">
      <div class="card-header">
        <div>
          <div class="card-title">⚡ Pipeline — Re-process Data</div>
          <div class="card-sub">Reads existing Parquet from Volume → rebuilds Delta tables</div>
        </div>
      </div>
      <div class="pipeline-actions">
        <button class="btn" onclick="triggerPipeline()">▶ Run Pipeline</button>
        <div id="status" class="status-pill" style="display:none"></div>
      </div>
      <div class="pipeline-info" style="margin-top:16px;">
        <div class="info-row"><span class="info-key">Catalog</span><span class="info-val">serverless_stable_3n0ihb_catalog</span></div>
        <div class="info-row"><span class="info-key">Schema</span><span class="info-val">gefs</span></div>
        <div class="info-row"><span class="info-key">Variables</span><span class="info-val">7 atmospheric</span></div>
        <div class="info-row"><span class="info-key">Forecast hours</span><span class="info-val">0h → 120h (6 steps)</span></div>
      </div>
      <pre id="pipelineLog" style="display:none;margin-top:12px;font-size:11px;"></pre>
    </div>

    <div class="card">
      <div class="card-header">
        <div class="card-title">📊 Job Run History</div>
        <button class="btn btn-sec" onclick="loadAdmin()" style="font-size:12px;padding:6px 12px;">↻ Refresh</button>
      </div>
      <div id="adminJobs"><span style="color:var(--muted);font-size:13px;">Loading…</span></div>
    </div>

    <div class="card" style="grid-column:1/-1;">
      <div class="card-header">
        <div class="card-title">🔧 Application Logs</div>
        <button class="btn btn-sec" onclick="loadDebug()" style="font-size:12px;padding:6px 12px;">↻ Refresh</button>
      </div>
      <div id="debugOut"></div>
    </div>

  </div>
</div>

<script src="/app.js"></script>
</body>
</html>"""

APP_JS = r"""
const VARS_LABEL = {
  temperature_2m:'Temperature 2m (K)', wind_u_10m:'Wind U 10m (m/s)',
  wind_v_10m:'Wind V 10m (m/s)', total_precipitation:'Precipitation (m)',
  relative_humidity_2m:'Relative Humidity 2m (%)', sea_level_pressure:'Sea Level Pressure (Pa)',
  cape:'CAPE (J/kg)'
};
let convId = null;

function show(tab, btn) {
  document.querySelectorAll('.tab').forEach(t=>t.classList.remove('active'));
  document.querySelectorAll('nav button').forEach(b=>b.classList.remove('active'));
  document.getElementById(tab).classList.add('active');
  if (btn) btn.classList.add('active');
  if (tab === 'admin') loadAdmin();
}

async function loadSelects() {
  try {
    const [vars, hours, stats] = await Promise.all([
      fetch('/api/variables').then(r=>r.json()),
      fetch('/api/hours').then(r=>r.json()),
      fetch('/api/stats').then(r=>r.json()).catch(()=>[]),
    ]);
    ['mapVar','trendVar'].forEach(id=>{
      const s = document.getElementById(id);
      if (s) s.innerHTML = vars.map(v=>`<option value="${v}">${VARS_LABEL[v]||v}</option>`).join('');
    });
    const ms = document.getElementById('mapHour');
    if (ms) ms.innerHTML = hours.map(h=>`<option value="${h}">${h}h</option>`).join('');
    // KPIs + country picker
    if (Array.isArray(stats) && stats.length) {
      const countrySet = [...new Set(stats.map(d=>d.country_name))].sort();
      document.getElementById('kpi-countries').textContent = countrySet.length;
      document.getElementById('kpi-rows').textContent = (stats.length * vars.length * hours.length).toLocaleString();
      const tc = document.getElementById('trendCountry');
      if (tc) {
        const prev = tc.value || 'Germany';
        tc.innerHTML = countrySet.map(c=>`<option value="${c}"${c===prev?' selected':''}>${c}</option>`).join('');
      }
    }
    loadMap(); loadTrend();
  } catch(e) { console.error('loadSelects failed:', e); }
}

async function loadMap() {
  const v = document.getElementById('mapVar').value;
  const h = document.getElementById('mapHour').value;
  document.getElementById('mapChart').innerHTML = '<p style="color:#9ca3af;padding:20px">Loading...</p>';
  const data = await fetch(`/api/stats?variable=${v}&hour=${h}`).then(r=>r.json());
  if (data.error) { document.getElementById('mapChart').innerHTML = `<p style="color:#fca5a5">${data.error}</p>`; return; }
  const locs = data.map(d=>d.country_name);
  const vals = data.map(d=>parseFloat(d.avg_value));
  await Plotly.newPlot('mapChart', [{
    type:'choropleth', locations:locs, locationmode:'country names', z:vals,
    colorscale:'RdYlBu', reversescale:true,
    hovertemplate:'<b>%{location}</b><br>%{z:.2f}<extra></extra>',
  }], {
    title:{text:`${VARS_LABEL[v]||v} — Hour ${h}h · Click a country to see its forecast trend`, font:{color:'#94a3b8',size:12}},
    paper_bgcolor:'#070c18', plot_bgcolor:'#070c18',
    geo:{showframe:false, showcoastlines:true, bgcolor:'#070c18',
         landcolor:'#111d30', coastlinecolor:'#1e2d45', showocean:true, oceancolor:'#070c18'},
    margin:{l:0,r:0,t:30,b:0},
    coloraxis:{colorbar:{tickfont:{color:'#64748b'},bgcolor:'#0d1424',bordercolor:'#1e2d45'}},
  });
  // Country click → switch to trend tab
  document.getElementById('mapChart').on('plotly_click', function(d) {
    if (!d.points || !d.points.length) return;
    const country = d.points[0].location;
    const tc = document.getElementById('trendCountry');
    if (tc) { tc.value = country; }
    const trendBtn = document.querySelector('nav button:nth-child(2)');
    show('trend', trendBtn);
    loadTrend();
  });
}

async function loadTrend() {
  const country = document.getElementById('trendCountry').value;
  const v = document.getElementById('trendVar').value;
  const hours = [0,24,48,72,96,120];
  const pts = await Promise.all(hours.map(h=>
    fetch(`/api/stats?variable=${v}&hour=${h}`).then(r=>r.json())
  ));
  const y = pts.map(p=>{const r=p.find(d=>d.country_name===country); return r?parseFloat(r.avg_value):null;});
  const yMin = pts.map(p=>{const r=p.find(d=>d.country_name===country); return r?parseFloat(r.min_value):null;});
  const yMax = pts.map(p=>{const r=p.find(d=>d.country_name===country); return r?parseFloat(r.max_value):null;});
  Plotly.newPlot('trendChart', [
    {x:hours, y:yMax, name:'Max', fill:'tonexty', fillcolor:'rgba(255,107,53,0.1)', line:{color:'transparent'}},
    {x:hours, y:y, name:'Avg', line:{color:'#ff6b35',width:2}, mode:'lines+markers'},
    {x:hours, y:yMin, name:'Min', fill:'tozeroy', fillcolor:'rgba(255,107,53,0.1)', line:{color:'transparent'}},
  ], {
    title:{text:`${country} — ${VARS_LABEL[v]||v}`, font:{color:'#fafafa'}},
    paper_bgcolor:'#0f1117', plot_bgcolor:'#1c1e26',
    xaxis:{title:{text:'Forecast Hour (h)'},color:'#9ca3af',gridcolor:'#2a2d3a'},
    yaxis:{color:'#9ca3af',gridcolor:'#2a2d3a'},
    legend:{font:{color:'#9ca3af'}},
    margin:{l:60,r:20,t:50,b:50},
  });
}

let pipelineRunId = null;
async function triggerPipeline() {
  const st = document.getElementById('status');
  const log = document.getElementById('pipelineLog');
  st.style.display='inline-flex'; st.textContent='⏳ Starting...'; st.className='status-pill';
  log.style.display='none';
  try {
    const r = await fetch('/api/trigger-pipeline',{method:'POST'}).then(r=>r.json());
    if (r.error) throw new Error(r.error);
    pipelineRunId = r.run_id;
    st.textContent=`✓ Run #${r.run_id} started`; st.className='status-pill ok';
    log.style.display='block'; log.textContent=`Run #${r.run_id} in progress…`;
    pollPipeline();
  } catch(e) {
    st.textContent=`✗ ${e.message}`; st.className='status-pill err';
  }
}
async function pollPipeline() {
  if (!pipelineRunId) return;
  const s = await fetch(`/api/job-status/${pipelineRunId}`).then(r=>r.json());
  document.getElementById('pipelineLog').textContent = JSON.stringify(s,null,2);
  if (s.state !== 'TERMINATED' && s.state !== 'INTERNAL_ERROR') {
    setTimeout(pollPipeline, 10000);
  } else {
    const st = document.getElementById('status');
    st.textContent = s.result === 'SUCCESS' ? '✓ Completed' : `✗ ${s.result||s.state}`;
    st.className = `status-pill ${s.result==='SUCCESS'?'ok':'err'}`;
  }
}

async function sendMsg() {
  const inp = document.getElementById('chatInput');
  const q = inp.value.trim();
  if (!q) return;
  inp.value = '';
  addMsg(q, 'user');
  addMsg('...', 'bot', 'thinking');
  try {
    const r = await fetch('/api/genie/ask',{
      method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({question:q, conversation_id:convId})
    }).then(r=>r.json());
    document.querySelector('.msg-bot .thinking')?.closest('.msg-bot')?.remove();
    let html = '';
    if (r.answer) {
      html = r.answer.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
      if (html.includes('|')) {
        const lines = html.split('\n');
        let tbl = '<div style="overflow-x:auto;margin-top:8px;"><table class="result-table">';
        let hdr = true;
        lines.forEach(ln => {
          if (ln.match(/^[\|\s\-:]+$/)) { hdr=false; return; }
          const cells = ln.split('|').filter((_,j,a)=>j>0&&j<a.length-1);
          if (!cells.length) return;
          const tag = hdr ? 'th' : 'td';
          tbl += '<tr>'+cells.map(c=>`<${tag}>${c.trim()}</${tag}>`).join('')+'</tr>';
        });
        tbl += '</table></div>';
        html = tbl;
      }
      if (r.genie_url) html += `<br><small><a href="${r.genie_url}" target="_blank" style="color:#9ca3af;">Open in Genie</a></small>`;
    } else if (r.error) {
      html = `<span style="color:#f87171;">${r.error}</span>`;
      if (r.genie_url) html += ` <a href="${r.genie_url}" target="_blank" style="color:#ff6b35;">Open Genie</a>`;
    } else {
      html = JSON.stringify(r).slice(0,300);
    }
    addMsg(html, 'bot');
  } catch(e) {
    document.querySelector('.msg-bot .thinking')?.closest('.msg-bot')?.remove();
    addMsg('Error: '+e.message, 'bot');
  }
}
function addMsg(text, role, cls='') {
  const box = document.getElementById('chatBox');
  const div = document.createElement('div');
  div.className = `msg-${role}`;
  if (cls === 'thinking') {
    div.innerHTML = `<div class="bubble thinking"><div class="typing-dots"><span></span><span></span><span></span></div></div>`;
  } else {
    div.innerHTML = `<div class="bubble ${cls}">${text}</div>`;
  }
  box.appendChild(div);
  box.scrollTop = box.scrollHeight;
}
function clearChat() {
  document.getElementById('chatBox').innerHTML=
    '<div class="msg-bot"><div class="bubble">👋 Ask me anything about the GEFS forecast data.</div></div>';
  convId=null;
}
function askSample(el) {
  document.getElementById('chatInput').value = el.textContent;
  sendMsg();
}

async function loadAdmin() {
  const el = document.getElementById('adminJobs');
  if (!el) return;
  el.innerHTML = '<span style="color:var(--muted);font-size:13px;">Loading…</span>';
  try {
    const d = await fetch('/api/admin').then(r=>r.json());
    if (d.error) { el.innerHTML = `<span style="color:var(--red);font-size:13px;">${d.error}</span>`; return; }
    let html = '<div style="display:flex;flex-direction:column;gap:10px;">';
    for (const j of (d.jobs||[])) {
      const ok = j.result === 'SUCCESS';
      const running = j.state === 'RUNNING';
      const icon = running ? '⏳' : ok ? '✓' : j.result ? '✗' : '—';
      const color = running ? 'var(--amber)' : ok ? 'var(--green)' : j.result ? 'var(--red)' : 'var(--muted)';
      const dur = j.duration_s != null ? `${Math.floor(j.duration_s/60)}m ${j.duration_s%60}s` : '—';
      html += `<div style="background:var(--surface2);border:1px solid var(--border);border-radius:8px;padding:12px;">
        <div style="display:flex;justify-content:space-between;align-items:center;">
          <span style="font-size:13px;font-weight:600;">${j.label}</span>
          <span style="color:${color};font-size:12px;font-weight:600;">${icon} ${running?'Running':j.result||j.state}</span>
        </div>
        <div style="display:flex;gap:16px;margin-top:6px;font-size:12px;color:var(--muted);">
          <span>Run #${j.run_id}</span>
          <span>Duration: ${dur}</span>
        </div>
      </div>`;
    }
    if (!d.jobs?.length) html += '<span style="color:var(--muted);font-size:13px;">No runs found</span>';
    html += '</div>';
    el.innerHTML = html;
  } catch(e) { el.innerHTML = `<span style="color:var(--red);font-size:13px;">Error: ${e.message}</span>`; }
}

async function loadDebug() {
  const r = await fetch('/debug/logs').then(r=>r.text());
  document.getElementById('debugOut').innerHTML = r;
}

document.addEventListener('DOMContentLoaded', loadSelects);
"""

ACME_LOGO_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 120 36" width="120" height="36">
  <defs>
    <linearGradient id="g" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" style="stop-color:#3b82f6"/>
      <stop offset="100%" style="stop-color:#8b5cf6"/>
    </linearGradient>
  </defs>
  <!-- Diamond mark -->
  <polygon points="14,4 24,18 14,32 4,18" fill="url(#g)" opacity="0.9"/>
  <polygon points="14,9 20,18 14,27 8,18" fill="#070c18" opacity="0.4"/>
  <!-- ACME wordmark -->
  <text x="32" y="24" font-family="-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif"
        font-size="17" font-weight="800" letter-spacing="1" fill="#f1f5f9">ACME</text>
</svg>"""

@app.route("/logo.svg")
def serve_logo():
    custom = os.getenv("CUSTOMER_LOGO_SVG", "")
    return Response(custom or ACME_LOGO_SVG, mimetype="image/svg+xml",
                    headers={"Cache-Control": "public, max-age=86400"})

@app.route("/app.js")
def serve_js():
    return Response(APP_JS, mimetype="application/javascript",
                    headers={"Cache-Control": "no-cache"})

@app.route("/favicon.ico")
def favicon():
    return Response(status=204)

@app.route("/")
def index():
    logger.info("GET /")
    if CUSTOMER_LOGO_URL:
        logo_html = f'<img src="{CUSTOMER_LOGO_URL}" alt="{CUSTOMER_NAME}" style="height:32px;border-radius:6px;object-fit:contain;background:#fff;padding:2px 6px;">'
    else:
        initials = "".join(w[0] for w in CUSTOMER_NAME.split()[:2]).upper()
        logo_html = f'<div class="logo" title="{CUSTOMER_NAME}">{initials}</div>'
    page = HTML.replace("{customer_name}", CUSTOMER_NAME).replace("{customer_logo_html}", logo_html)
    return Response(page, mimetype="text/html")

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8050"))
    logger.info(f"Starting Flask on port {port}")
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
