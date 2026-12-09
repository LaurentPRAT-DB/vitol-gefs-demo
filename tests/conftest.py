"""Shared fixtures for GEFS demo end-user tests."""

import os
import pytest
from databricks.sdk import WorkspaceClient

PROFILE     = os.getenv("DATABRICKS_PROFILE", "FEVM_SERVERLESS_STABLE")
CATALOG     = "serverless_stable_3n0ihb_catalog"
SCHEMA      = "gefs"
WAREHOUSE   = "b868e84cedeb4262"
APP_URL     = "https://gefs-explorer-7474645572615955.aws.databricksapps.com"
GEFS_DATE   = "20261201"
GEFS_MEMBER = "gec00"
FORECAST_HOURS = [0, 24, 48, 72, 96, 120]
VARIABLES = [
    "temperature_2m", "wind_u_10m", "wind_v_10m", "precipitation",
    "relative_humidity_2m", "sea_level_pressure", "cape",
]

TBL_COUNTRIES = f"{CATALOG}.{SCHEMA}.country_polygons"
TBL_GRID_MAP  = f"{CATALOG}.{SCHEMA}.grid_country_map"
TBL_GEFS_RAW  = f"{CATALOG}.{SCHEMA}.gefs_raw"
TBL_STATS     = f"{CATALOG}.{SCHEMA}.country_stats"


@pytest.fixture(scope="session")
def w():
    return WorkspaceClient(profile=PROFILE)


@pytest.fixture(scope="session")
def sql(w):
    """Execute SQL and return rows as list[dict]."""
    def _run(query: str, row_limit: int = 500) -> list[dict]:
        result = w.statement_execution.execute_statement(
            warehouse_id=WAREHOUSE,
            statement=query,
            wait_timeout="50s",
        )
        if not result.result or not result.result.data_array:
            return []
        cols = [c.name for c in result.manifest.schema.columns]
        return [dict(zip(cols, row)) for row in result.result.data_array[:row_limit]]
    return _run
