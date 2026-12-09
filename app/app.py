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
<title>GEFS Forecast Explorer</title>
<script src="https://cdn.plot.ly/plotly-2.27.0.min.js"></script>
<style>
  body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;margin:0;background:#0f1117;color:#fafafa;}
  header{background:#1c1e26;padding:16px 24px;display:flex;align-items:center;gap:12px;border-bottom:1px solid #2a2d3a;}
  header h1{margin:0;font-size:20px;font-weight:600;}
  nav{background:#1c1e26;padding:0 24px;border-bottom:1px solid #2a2d3a;display:flex;gap:4px;}
  nav button{background:none;border:none;color:#9ca3af;padding:12px 16px;cursor:pointer;font-size:14px;border-bottom:2px solid transparent;}
  nav button.active{color:#ff6b35;border-bottom-color:#ff6b35;}
  .tab{display:none;padding:24px;} .tab.active{display:block;}
  select,input{background:#1c1e26;border:1px solid #2a2d3a;color:#fafafa;padding:8px 12px;border-radius:6px;font-size:14px;}
  .btn{background:#ff6b35;color:#fff;border:none;padding:10px 20px;border-radius:6px;cursor:pointer;font-size:14px;font-weight:500;}
  .btn:hover{background:#e55a28;}
  .btn-sec{background:#2a2d3a;color:#fafafa;}
  .row{display:flex;gap:16px;align-items:center;margin-bottom:16px;flex-wrap:wrap;}
  #status{padding:8px 12px;border-radius:6px;font-size:13px;}
  .ok{background:#14532d;color:#86efac;} .err{background:#450a0a;color:#fca5a5;}
  .chat-box{background:#1c1e26;border:1px solid #2a2d3a;border-radius:8px;padding:16px;min-height:200px;max-height:400px;overflow-y:auto;margin-bottom:12px;}
  .msg-user{text-align:right;margin:8px 0;} .msg-bot{text-align:left;margin:8px 0;}
  .bubble{display:inline-block;padding:8px 14px;border-radius:12px;max-width:80%;font-size:14px;line-height:1.5;}
  .msg-user .bubble{background:#ff6b35;color:#fff;} .msg-bot .bubble{background:#2a2d3a;}
  .chat-input{display:flex;gap:8px;} .chat-input input{flex:1;}
  pre{background:#1c1e26;padding:16px;border-radius:8px;font-size:12px;overflow-x:auto;}
</style>
</head>
<body>
<header>
  <span style="font-size:24px">🌍</span>
  <h1>GEFS Forecast Explorer</h1>
  <span style="margin-left:auto;font-size:12px;color:#9ca3af;">NOAA GEFS 2026-12-01 · 00z</span>
</header>
<nav>
  <button class="active" onclick="show('map',this)">World Map</button>
  <button onclick="show('trend',this)">Forecast Trend</button>
  <button onclick="show('pipeline',this)">Run Pipeline</button>
  <button onclick="show('genie',this)">Ask Genie</button>
  <button onclick="show('debug',this)">Debug</button>
</nav>

<div id="map" class="tab active">
  <div class="row">
    <label>Variable <select id="mapVar" onchange="loadMap()"></select></label>
    <label>Hour <select id="mapHour" onchange="loadMap()"></select></label>
  </div>
  <div id="mapChart" style="height:500px"></div>
</div>

<div id="trend" class="tab">
  <div class="row">
    <label>Country <input id="trendCountry" value="Germany" onchange="loadTrend()"></label>
    <label>Variable <select id="trendVar" onchange="loadTrend()"></select></label>
  </div>
  <div id="trendChart" style="height:400px"></div>
</div>

<div id="pipeline" class="tab">
  <h3>GEFS Pipeline</h3>
  <div class="row">
    <button class="btn" onclick="triggerPipeline()">▶ Run Pipeline</button>
    <span id="status"></span>
  </div>
  <pre id="pipelineLog"></pre>
</div>

<div id="genie" class="tab">
  <h3>Ask Genie about GEFS Forecasts</h3>
  <div style="margin-bottom:12px;display:flex;align-items:center;gap:12px;flex-wrap:wrap;">
    <a href="https://fevm-serverless-stable-3n0ihb.cloud.databricks.com/genie/rooms/01f1f3d93bb114d6b9e6b32aabdb42c3"
       target="_blank" class="btn" style="text-decoration:none;">Open Genie Space ↗</a>
    <span style="font-size:13px;color:#9ca3af;">Opens the full Databricks Genie conversational interface</span>
  </div>
  <div class="chat-box" id="chatBox"></div>
  <div class="chat-input">
    <input id="chatInput" placeholder="Which countries have the highest temperature at hour 0?" onkeydown="if(event.key==='Enter')sendMsg()">
    <button class="btn" onclick="sendMsg()">Ask</button>
    <button class="btn btn-sec" onclick="clearChat()">Clear</button>
  </div>
  <div style="margin-top:12px;font-size:13px;color:#9ca3af;">
    Sample: "Compare precipitation between Germany and France" ·
    "Which countries have CAPE above 500?" ·
    "Show wind speed for Japan"
  </div>
</div>

<div id="debug" class="tab">
  <h3>Debug Logs</h3>
  <button class="btn btn-sec" onclick="loadDebug()">Refresh logs</button>
  <div id="debugOut" style="margin-top:16px"></div>
</div>

<script src="/app.js"></script>
</body>
</html>"""

APP_JS = r"""
const VARS_LABEL = {
  temperature_2m:'Temperature 2m (K)', wind_u_10m:'Wind U 10m (m/s)',
  wind_v_10m:'Wind V 10m (m/s)', precipitation:'Precipitation (m)',
  relative_humidity_2m:'Relative Humidity 2m (%)', sea_level_pressure:'Sea Level Pressure (Pa)',
  cape:'CAPE (J/kg)'
};
let convId = null;

function show(tab, btn) {
  document.querySelectorAll('.tab').forEach(t=>t.classList.remove('active'));
  document.querySelectorAll('nav button').forEach(b=>b.classList.remove('active'));
  document.getElementById(tab).classList.add('active');
  if (btn) btn.classList.add('active');
}

async function loadSelects() {
  try {
    const [vars, hours] = await Promise.all([
      fetch('/api/variables').then(r=>r.json()),
      fetch('/api/hours').then(r=>r.json()),
    ]);
    ['mapVar','trendVar'].forEach(id=>{
      const s = document.getElementById(id);
      s.innerHTML = vars.map(v=>`<option value="${v}">${VARS_LABEL[v]||v}</option>`).join('');
    });
    const ms = document.getElementById('mapHour');
    ms.innerHTML = hours.map(h=>`<option value="${h}">${h}h</option>`).join('');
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
  Plotly.newPlot('mapChart', [{
    type:'choropleth', locations:locs, locationmode:'country names', z:vals,
    colorscale:'RdYlBu', reversescale:true,
    hovertemplate:'<b>%{location}</b><br>%{z:.2f}<extra></extra>',
  }], {
    title:{text:`${VARS_LABEL[v]||v} — Hour ${h}h`, font:{color:'#fafafa'}},
    paper_bgcolor:'#0f1117', plot_bgcolor:'#0f1117',
    geo:{showframe:false, showcoastlines:true, bgcolor:'#0f1117',
         landcolor:'#1c1e26', coastlinecolor:'#4a5568'},
    margin:{l:0,r:0,t:40,b:0},
    coloraxis:{colorbar:{tickfont:{color:'#9ca3af'}}},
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
  document.getElementById('status').textContent = 'Starting...';
  document.getElementById('status').className = '';
  try {
    const r = await fetch('/api/trigger-pipeline',{method:'POST'}).then(r=>r.json());
    if (r.error) throw new Error(r.error);
    pipelineRunId = r.run_id;
    document.getElementById('status').textContent = `Run #${r.run_id} started`;
    document.getElementById('status').className = 'ok';
    document.getElementById('pipelineLog').textContent = `Run #${r.run_id} in progress...`;
    pollPipeline();
  } catch(e) {
    document.getElementById('status').textContent = e.message;
    document.getElementById('status').className = 'err';
  }
}
async function pollPipeline() {
  if (!pipelineRunId) return;
  const s = await fetch(`/api/job-status/${pipelineRunId}`).then(r=>r.json());
  document.getElementById('pipelineLog').textContent = JSON.stringify(s,null,2);
  if (s.state !== 'TERMINATED' && s.state !== 'INTERNAL_ERROR') {
    setTimeout(pollPipeline, 10000);
  } else {
    document.getElementById('status').textContent = s.result || s.state;
    document.getElementById('status').className = s.result === 'SUCCESS' ? 'ok' : 'err';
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
    document.querySelector('.bubble.thinking')?.remove();
    let html = '';
    if (r.answer) {
      html = r.answer.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
      if (html.includes('|')) {
        const lines = html.split('\n');
        let tbl = '<table style="border-collapse:collapse;font-size:13px;margin-top:8px;">';
        lines.forEach((ln,i) => {
          if (ln.match(/^[\|\s\-:]+$/)) return;
          const cells = ln.split('|').filter((_,j,a)=>j>0&&j<a.length-1);
          const tag = i===0 ? 'th' : 'td';
          const style = i===0 ? 'style="padding:4px 8px;border:1px solid #2a2d3a;background:#1c1e26;"' : 'style="padding:4px 8px;border:1px solid #2a2d3a;"';
          tbl += '<tr>'+cells.map(c=>`<${tag} ${style}>${c.trim()}</${tag}>`).join('')+'</tr>';
        });
        tbl += '</table>';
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
    document.querySelector('.bubble.thinking')?.remove();
    addMsg('Error: '+e.message, 'bot');
  }
}
function addMsg(text, role, cls='') {
  const box = document.getElementById('chatBox');
  const div = document.createElement('div');
  div.className = `msg-${role}`;
  div.innerHTML = `<span class="bubble ${cls}">${text}</span>`;
  box.appendChild(div);
  box.scrollTop = box.scrollHeight;
}
function clearChat() { document.getElementById('chatBox').innerHTML=''; convId=null; }

async function loadDebug() {
  const r = await fetch('/debug/logs').then(r=>r.text());
  document.getElementById('debugOut').innerHTML = r;
}

document.addEventListener('DOMContentLoaded', loadSelects);
"""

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
    return Response(HTML, mimetype="text/html")

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8050"))
    logger.info(f"Starting Flask on port {port}")
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
