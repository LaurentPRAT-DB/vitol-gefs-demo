# Databricks notebook source
# MAGIC %md # Genie Space Setup — GEFS Forecast Analytics
# MAGIC Idempotent: finds existing space by name or creates a new one.
# MAGIC Outputs the space ID to notebook exit value (used by install.sh).

# COMMAND ----------
# MAGIC %run ../notebooks/00_config

# COMMAND ----------
import requests

GENIE_SPACE_NAME = "GEFS Forecast Analytics"
GENIE_DESCRIPTION = (
    "Ask questions about NOAA GEFS ensemble forecast statistics. "
    "Covers average, minimum, and maximum of 7 atmospheric variables "
    "(temperature, wind U/V, precipitation, relative humidity, "
    "sea-level pressure, CAPE) per country and forecast hour."
)
GENIE_TABLES = [TBL_COUNTRY_STATS, TBL_COUNTRIES]

# Use Databricks notebook context for auth — works on any compute
_ctx   = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
_token = _ctx.apiToken().get()
_host  = _ctx.apiUrl().get()
_hdrs  = {"Authorization": f"Bearer {_token}", "Content-Type": "application/json"}

def _genie_get(path):
    r = requests.get(f"{_host}{path}", headers=_hdrs, timeout=30)
    r.raise_for_status()
    return r.json()

def _genie_post(path, body):
    r = requests.post(f"{_host}{path}", headers=_hdrs, json=body, timeout=30)
    r.raise_for_status()
    return r.json()

# COMMAND ----------
# DBTITLE 1,Find existing or create Genie space
space_id = None
try:
    resp = _genie_get("/api/2.0/genie/spaces")
    for s in resp.get("spaces", []):
        # API returns 'title' or 'display_name' depending on version
        name = s.get("title") or s.get("display_name", "")
        if name == GENIE_SPACE_NAME:
            space_id = s.get("space_id") or s.get("id")
            print(f"Found existing space: {space_id}  ('{GENIE_SPACE_NAME}')")
            break
except Exception as e:
    print(f"Error listing spaces: {e}")

if space_id is None:
    # Find a running warehouse
    whs = _genie_get("/api/2.0/sql/warehouses")
    wh_id = next(
        (w["id"] for w in whs.get("warehouses", []) if w.get("state") == "RUNNING"),
        whs["warehouses"][0]["id"]
    )
    # serialized_space defines tables + sample questions
    # (correct body format: title + warehouse_id + serialized_space)
    import json
    serialized = json.dumps({
        "version": 2,
        "config": {
            "sample_questions": [
                {"question": ["Which 10 countries have the highest average temperature at forecast hour 0?"]},
                {"question": ["Compare precipitation between Germany and France across all forecast hours."]},
                {"question": ["Which countries have CAPE above 500 J/kg?"]},
                {"question": ["Show wind speed for the United States at hour 48."]},
                {"question": ["What is the average temperature trend for Australia over the 5-day forecast?"]},
            ]
        },
        "data_sources": {
            "tables": [{"identifier": t} for t in GENIE_TABLES]
        }
    })
    body = {
        "title":            GENIE_SPACE_NAME,
        "description":      GENIE_DESCRIPTION,
        "warehouse_id":     wh_id,
        "serialized_space": serialized,
    }
    new_space = _genie_post("/api/2.0/genie/spaces", body)
    space_id = new_space.get("space_id") or new_space.get("id")
    print(f"Created new space: {space_id}")

# COMMAND ----------
# DBTITLE 1,Grant account users CAN_USE on the space
perm_body = {
    "access_control_list": [
        {"group_name": "users", "permission_level": "CAN_USE"},
        {"group_name": "admins", "permission_level": "CAN_MANAGE"},
    ]
}
try:
    r = requests.patch(
        f"{_host}/api/2.0/permissions/genie/rooms/{space_id}",
        headers=_hdrs,
        json=perm_body,
        timeout=30,
    )
    print(f"Permission grant status: {r.status_code} {r.text[:200]}")
except Exception as e:
    print(f"Permission grant failed (non-fatal): {e}")

# COMMAND ----------
print(f"\nGenie Space ID: {space_id}")
print(f"Name          : {GENIE_SPACE_NAME}")
print(f"Tables        : {GENIE_TABLES}")
dbutils.notebook.exit(space_id)
