"""GEFS Forecast Explorer — Databricks App (Streamlit)"""

import os, time, json
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState

# ── Config ──────────────────────────────────────────────────────────────────
CATALOG         = os.getenv("CATALOG", "serverless_stable_3n0ihb_catalog")
SCHEMA          = os.getenv("SCHEMA", "gefs")
PIPELINE_JOB_ID = int(os.getenv("PIPELINE_JOB_ID", "0"))
DATA_INIT_JOB_ID = int(os.getenv("DATA_INIT_JOB_ID", "0"))
GENIE_SPACE_NAME = "GEFS Forecast Analytics"  # discovered at runtime

TBL_STATS    = f"{CATALOG}.{SCHEMA}.country_stats"
TBL_COUNTRIES = f"{CATALOG}.{SCHEMA}.country_polygons"

VARIABLE_LABELS = {
    "temperature_2m":        "Temperature 2m (K)",
    "wind_u_10m":            "Wind U 10m (m/s)",
    "wind_v_10m":            "Wind V 10m (m/s)",
    "precipitation":         "Precipitation (m)",
    "relative_humidity_2m":  "Relative Humidity 2m (%)",
    "sea_level_pressure":    "Sea Level Pressure (Pa)",
    "solar_radiation":       "Solar Radiation (W/m²)",
    "total_cloud_cover":     "Total Cloud Cover (%)",
    "specific_humidity_2m":  "Specific Humidity 2m (kg/kg)",
    "cape":                  "CAPE (J/kg)",
}

st.set_page_config(
    page_title="GEFS Forecast Explorer",
    page_icon="🌍",
    layout="wide",
)

# ── SDK client (lazy — do NOT call at module level, proxy times out) ──────────
@st.cache_resource
def get_client() -> WorkspaceClient:
    return WorkspaceClient()

@st.cache_data(ttl=1800)
def _get_genie_space_id() -> str:
    """Auto-discover Genie space by name via REST (avoids SDK version issues)."""
    try:
        import requests as _r
        _w = get_client()
        host = os.getenv("DATABRICKS_HOST", _w.config.host or "").rstrip("/")
        token = os.getenv("DATABRICKS_TOKEN", "") or os.getenv("DATABRICKS_CLIENT_SECRET", "")
        if not token:
            try:
                token = _w.config.token or ""
            except Exception:
                return ""
        hdrs = {"Authorization": f"Bearer {token}"}
        resp = _r.get(f"{host}/api/2.0/genie/spaces", headers=hdrs, timeout=10)
        if resp.ok:
            for s in resp.json().get("spaces", []):
                if (s.get("title") or s.get("display_name", "")) == GENIE_SPACE_NAME:
                    return s.get("space_id") or s.get("id", "")
    except Exception:
        pass
    return ""

@st.cache_data(ttl=600)
def _get_warehouse_id() -> str:
    # Prefer explicit env var, then find a running warehouse
    env_wh = os.getenv("SQL_WAREHOUSE_ID", "")
    if env_wh:
        return env_wh
    warehouses = list(get_client().warehouses.list())
    # prefer RUNNING
    for wh in warehouses:
        if wh.state and wh.state.value == "RUNNING":
            return wh.id
    if warehouses:
        return warehouses[0].id
    raise RuntimeError("No SQL warehouses found")

# ── SQL helpers ──────────────────────────────────────────────────────────────
@st.cache_data(ttl=120)
def run_sql(query: str) -> pd.DataFrame:
    wh_id = _get_warehouse_id()
    result = get_client().statement_execution.execute_statement(
        warehouse_id=wh_id,
        statement=query,
        wait_timeout="50s",
    )
    if result.result and result.result.data_array and result.manifest:
        cols = [c.name for c in result.manifest.schema.columns]
        return pd.DataFrame(result.result.data_array, columns=cols)
    return pd.DataFrame()

# ── Sidebar ───────────────────────────────────────────────────────────────────
st.sidebar.image("https://www.databricks.com/wp-content/uploads/2024/06/databricks-logo.svg", width=160)
st.sidebar.markdown("### NOAA GEFS Explorer")
st.sidebar.caption("GEFS 0.25° ensemble forecast · `gefs.20261201/00z`")

page = st.sidebar.radio(
    "Navigate",
    ["🌍 World Map", "📊 Country Compare", "📈 Forecast Trend", "⚙️ Run Pipeline", "💬 Ask Genie"],
)

# ── Helper: check data exists ─────────────────────────────────────────────────
@st.cache_data(ttl=30)
def data_exists() -> bool:
    try:
        df = run_sql(f"SELECT 1 FROM {TBL_STATS} LIMIT 1")
        return len(df) > 0
    except Exception:
        return False

# ── Page: World Map ───────────────────────────────────────────────────────────
if page == "🌍 World Map":
    st.title("🌍 Global Forecast Map")
    st.caption("Average value per country at selected forecast hour")

    if not data_exists():
        st.warning("No data yet. Run the pipeline from **⚙️ Run Pipeline** first.")
    else:
        col1, col2 = st.columns([2, 2])
        variable = col1.selectbox("Variable", list(VARIABLE_LABELS.keys()),
                                   format_func=lambda k: VARIABLE_LABELS[k])
        hour_df = run_sql(
            f"SELECT DISTINCT forecast_hour FROM {TBL_STATS} ORDER BY forecast_hour"
        )
        hours = [int(h) for h in hour_df["forecast_hour"].tolist()] if len(hour_df) else [0]
        forecast_hour = col2.select_slider("Forecast Hour", options=hours)

        df = run_sql(f"""
            SELECT country_name, avg_value, min_value, max_value, grid_point_count
            FROM {TBL_STATS}
            WHERE variable = '{variable}'
              AND forecast_hour = {forecast_hour}
        """)

        if len(df) == 0:
            st.info("No data for selected combination.")
        else:
            df["avg_value"] = df["avg_value"].astype(float)
            fig = px.choropleth(
                df,
                locations="country_name",
                locationmode="country names",
                color="avg_value",
                hover_name="country_name",
                hover_data={"min_value": True, "max_value": True, "grid_point_count": True},
                color_continuous_scale="RdYlBu_r",
                title=f"{VARIABLE_LABELS[variable]} — Hour {forecast_hour:+03d}",
                labels={"avg_value": "Avg"},
            )
            fig.update_layout(
                height=500,
                geo=dict(showframe=False, showcoastlines=True),
                margin=dict(l=0, r=0, t=40, b=0),
            )
            st.plotly_chart(fig, use_container_width=True)

            with st.expander("Raw data table"):
                st.dataframe(df.sort_values("avg_value", ascending=False), use_container_width=True)

# ── Page: Country Compare ─────────────────────────────────────────────────────
elif page == "📊 Country Compare":
    st.title("📊 Country Comparison")

    if not data_exists():
        st.warning("No data yet. Run the pipeline first.")
    else:
        country_df = run_sql(
            f"SELECT DISTINCT country_name FROM {TBL_STATS} ORDER BY country_name"
        )
        all_countries = country_df["country_name"].tolist() if len(country_df) else []

        col1, col2 = st.columns(2)
        selected = col1.multiselect("Countries", all_countries,
                                    default=all_countries[:5] if all_countries else [])
        variable = col2.selectbox("Variable", list(VARIABLE_LABELS.keys()),
                                   format_func=lambda k: VARIABLE_LABELS[k])

        if selected:
            countries_sql = ", ".join(f"'{c}'" for c in selected)
            df = run_sql(f"""
                SELECT country_name, forecast_hour, avg_value, min_value, max_value
                FROM {TBL_STATS}
                WHERE variable = '{variable}'
                  AND country_name IN ({countries_sql})
                ORDER BY country_name, forecast_hour
            """)
            df["avg_value"] = df["avg_value"].astype(float)
            df["forecast_hour"] = df["forecast_hour"].astype(int)

            fig = px.line(
                df, x="forecast_hour", y="avg_value", color="country_name",
                markers=True,
                title=f"{VARIABLE_LABELS[variable]} — All Forecast Hours",
                labels={"forecast_hour": "Forecast Hour (h)", "avg_value": "Avg Value"},
            )
            st.plotly_chart(fig, use_container_width=True)

            # Heatmap: countries × hours
            pivot = df.pivot_table(index="country_name", columns="forecast_hour", values="avg_value")
            fig2 = px.imshow(
                pivot,
                title="Heatmap: Country × Forecast Hour",
                color_continuous_scale="RdYlBu_r",
                labels={"x": "Forecast Hour", "y": "Country", "color": "Avg"},
            )
            st.plotly_chart(fig2, use_container_width=True)

# ── Page: Forecast Trend ──────────────────────────────────────────────────────
elif page == "📈 Forecast Trend":
    st.title("📈 Forecast Trend — Single Country")

    if not data_exists():
        st.warning("No data yet.")
    else:
        country_df = run_sql(
            f"SELECT DISTINCT country_name FROM {TBL_STATS} ORDER BY country_name"
        )
        all_countries = country_df["country_name"].tolist() if len(country_df) else []
        country = st.selectbox("Country", all_countries)

        if country:
            df = run_sql(f"""
                SELECT variable, forecast_hour, avg_value, min_value, max_value
                FROM {TBL_STATS}
                WHERE country_name = '{country}'
                ORDER BY variable, forecast_hour
            """)
            for col in ["avg_value", "min_value", "max_value"]:
                df[col] = df[col].astype(float)
            df["forecast_hour"] = df["forecast_hour"].astype(int)

            variable = st.selectbox("Variable", list(VARIABLE_LABELS.keys()),
                                     format_func=lambda k: VARIABLE_LABELS[k])
            vdf = df[df["variable"] == variable]

            fig = go.Figure()
            fig.add_trace(go.Scatter(x=vdf["forecast_hour"], y=vdf["avg_value"],
                                     name="Avg", mode="lines+markers", line=dict(width=2)))
            fig.add_trace(go.Scatter(
                x=pd.concat([vdf["forecast_hour"], vdf["forecast_hour"][::-1]]),
                y=pd.concat([vdf["max_value"], vdf["min_value"][::-1]]),
                fill="toself", fillcolor="rgba(99,110,250,0.15)",
                line=dict(color="rgba(255,255,255,0)"),
                name="Min–Max range",
            ))
            fig.update_layout(
                title=f"{country} — {VARIABLE_LABELS[variable]}",
                xaxis_title="Forecast Hour (h)",
                yaxis_title="Value",
                hovermode="x unified",
            )
            st.plotly_chart(fig, use_container_width=True)

            # All variables as a grid
            st.subheader("All Variables")
            vars_df = df.groupby("variable").agg(
                avg_at_h0=("avg_value", "first"),
                avg_at_h120=("avg_value", "last"),
            ).reset_index()
            vars_df["change"] = vars_df["avg_at_h120"] - vars_df["avg_at_h0"]
            vars_df["variable_label"] = vars_df["variable"].map(
                lambda k: VARIABLE_LABELS.get(k, k)
            )
            st.dataframe(vars_df[["variable_label", "avg_at_h0", "avg_at_h120", "change"]],
                         use_container_width=True)

# ── Page: Run Pipeline ─────────────────────────────────────────────────────────
elif page == "⚙️ Run Pipeline":
    st.title("⚙️ Run GEFS Pipeline")
    st.caption("Triggers the full end-to-end ingestion job on Databricks.")

    if PIPELINE_JOB_ID == 0:
        st.warning("Pipeline job not configured. Run `./install.sh` to deploy.")
    else:
        col1, col2 = st.columns(2)
        if DATA_INIT_JOB_ID > 0 and col2.button("🔄 Re-init GRIB2 Data"):
            run = get_client().jobs.run_now(job_id=DATA_INIT_JOB_ID)
            st.info(f"Data init started (run #{run.run_id})")
        if col1.button("▶ Run Pipeline", type="primary"):
            run = get_client().jobs.run_now(job_id=PIPELINE_JOB_ID)
            st.session_state["run_id"] = run.run_id
            st.success(f"Started run #{run.run_id}")
            st.cache_data.clear()

        run_id = st.session_state.get("run_id")
        if run_id:
            with st.spinner(f"Monitoring run #{run_id}…"):
                for _ in range(120):  # poll up to 10 min
                    try:
                        run_info = get_client().jobs.get_run(run_id=run_id)
                        state = run_info.state
                        st.info(
                            f"State: `{state.life_cycle_state.value}` — "
                            f"Result: `{state.result_state.value if state.result_state else '…'}`"
                        )
                        if state.life_cycle_state in (
                            RunLifeCycleState.TERMINATED,
                            RunLifeCycleState.SKIPPED,
                            RunLifeCycleState.INTERNAL_ERROR,
                        ):
                            if state.result_state == RunResultState.SUCCESS:
                                st.success("Pipeline completed successfully!")
                                st.cache_data.clear()
                            else:
                                st.error(f"Pipeline failed: {state.state_message}")
                            break
                        time.sleep(5)
                    except Exception as e:
                        st.error(str(e))
                        break

# ── Page: Ask Genie ───────────────────────────────────────────────────────────
elif page == "💬 Ask Genie":
    st.title("💬 Ask Genie about GEFS Forecasts")
    st.caption("Natural-language queries over the country statistics table.")

    space_id = _get_genie_space_id()
    if not space_id:
        st.warning(
            f"Genie Space '{GENIE_SPACE_NAME}' not found. "
            "Run the **gefs_genie_setup** job from Databricks to create it."
        )
    else:
        if "genie_history" not in st.session_state:
            st.session_state["genie_history"] = []
            st.session_state["genie_conversation_id"] = None

        # Render chat history
        for msg in st.session_state["genie_history"]:
            role_icon = "🧑" if msg["role"] == "user" else "🤖"
            st.markdown(f"**{role_icon} {msg['role'].title()}:** {msg['content']}")
            if msg.get("sql"):
                with st.expander("SQL generated"):
                    st.code(msg["sql"], language="sql")

        question = st.chat_input("Ask a question about the forecast data…")
        if question:
            st.session_state["genie_history"].append({"role": "user", "content": question})

            with st.spinner("Thinking…"):
                try:
                    conv_id = st.session_state.get("genie_conversation_id")
                    if conv_id:
                        result = get_client().genie.ask_question_and_wait(
                            space_id=space_id,
                            conversation_id=conv_id,
                            content=question,
                        )
                    else:
                        result = get_client().genie.start_conversation_and_wait(
                            space_id=space_id,
                            content=question,
                        )
                        st.session_state["genie_conversation_id"] = result.conversation_id

                    # Extract answer text + SQL
                    answer_text = ""
                    sql_text = ""
                    for att in (result.attachments or []):
                        if hasattr(att, "text") and att.text:
                            answer_text = att.text.content or ""
                        if hasattr(att, "query") and att.query:
                            sql_text = att.query.query or ""

                    st.session_state["genie_history"].append({
                        "role":    "assistant",
                        "content": answer_text or "(no text response)",
                        "sql":     sql_text,
                    })
                except Exception as e:
                    st.error(f"Genie error: {e}")
            st.rerun()

        if st.session_state["genie_history"]:
            if st.button("🗑 Clear conversation"):
                st.session_state["genie_history"] = []
                st.session_state["genie_conversation_id"] = None
                st.rerun()

        # Sample prompts
        with st.expander("💡 Sample questions"):
            samples = [
                "Which 10 countries have the highest average temperature at hour 0?",
                "Compare precipitation between Germany and France across all hours.",
                "Which countries have CAPE above 500 J/kg?",
                "Show me wind speed for Australia at hour 48.",
                "What's the global average sea level pressure at hour 0?",
            ]
            for s in samples:
                if st.button(s, key=s):
                    st.session_state["genie_history"].append({"role": "user", "content": s})
                    st.rerun()
