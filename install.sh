#!/usr/bin/env bash
# install.sh — Full GEFS demo installation
# Usage: ./install.sh --profile FEVM_SERVERLESS_STABLE [--target dev|prod]
set -euo pipefail

PROFILE=""
TARGET="dev"

while [[ $# -gt 0 ]]; do
  case $1 in
    --profile) PROFILE="$2"; shift 2 ;;
    --target)  TARGET="$2";  shift 2 ;;
    *) echo "Unknown option: $1"; exit 1 ;;
  esac
done

if [[ -z "$PROFILE" ]]; then
  echo "Usage: $0 --profile <DATABRICKS_PROFILE> [--target dev|prod]"
  exit 1
fi

P="--profile $PROFILE"
T="-t $TARGET"

echo ""
echo "╔══════════════════════════════════════════════════════╗"
echo "║  GEFS Forecast Demo — Installation                  ║"
echo "║  Profile : $PROFILE"
echo "║  Target  : $TARGET"
echo "╚══════════════════════════════════════════════════════╝"
echo ""

# ── Step 1: Deploy bundle ─────────────────────────────────────────────────────
echo "▶ [1/3] Deploying bundle…"
databricks bundle deploy $T $P
echo "   ✓ Bundle deployed"
echo ""

# ── Step 2: Data init job ─────────────────────────────────────────────────────
echo "▶ [2/3] Running data init job (GRIB2 → UC Volume)…"
echo "   Downloads 6 GEFS files (~100 MB) and converts to Parquet."
echo "   Idempotent — safe to re-run."
echo ""

RUN_URL=$(databricks bundle run gefs_data_init $T $P --no-wait 2>&1 | grep "Run URL:" | awk '{print $NF}')
echo "   Run URL: $RUN_URL"

# Poll until terminal state
DATA_INIT_RUN_ID=$(databricks jobs list $P --output json 2>/dev/null | \
  python3 -c "
import sys,json
d=json.load(sys.stdin)
jobs = d if isinstance(d, list) else d.get('jobs',[])
for j in jobs:
    name = j.get('settings',{}).get('name','')
    if 'VITOL' in name and 'Init' in name:
        print(j['job_id'])
        break
  ")

echo "   Waiting for data init (job $DATA_INIT_RUN_ID)…"
while true; do
  STATE=$(databricks jobs list-runs --job-id "$DATA_INIT_RUN_ID" $P --output json 2>/dev/null | \
    python3 -c "
import sys,json; d=json.load(sys.stdin)
r=d[0] if isinstance(d,list) else d.get('runs',[])[0]
lcs=r.get('state',{}).get('life_cycle_state','')
res=r.get('state',{}).get('result_state','')
print(f'{lcs}|{res}')
    " 2>/dev/null)
  LCS=$(echo "$STATE" | cut -d'|' -f1)
  RES=$(echo "$STATE" | cut -d'|' -f2)
  printf "\r   State: %-20s" "$STATE"
  if [[ "$LCS" == "TERMINATED" || "$LCS" == "INTERNAL_ERROR" ]]; then
    echo ""
    if [[ "$RES" == "SUCCESS" ]]; then
      echo "   ✓ Data init succeeded"
    else
      echo "   ✗ Data init FAILED (state=$RES)"
      echo ""
      echo "   Fallback: run locally with cfgrib installed:"
      echo "     pip install cfgrib xarray pandas pyarrow requests databricks-sdk"
      echo "     python local_ingest/convert_gefs_local.py --profile $PROFILE"
      exit 1
    fi
    break
  fi
  sleep 15
done
echo ""

# ── Step 3: Pipeline job ──────────────────────────────────────────────────────
echo "▶ [3/3] Running pipeline job (countries → grid map → stats → validate)…"

PIPELINE_JOB_ID=$(databricks jobs list $P --output json 2>/dev/null | \
  python3 -c "
import sys,json
d=json.load(sys.stdin)
jobs = d if isinstance(d, list) else d.get('jobs',[])
for j in jobs:
    name = j.get('settings',{}).get('name','')
    if 'VITOL' in name and 'Pipeline' in name and 'Init' not in name:
        print(j['job_id'])
        break
  ")

echo "   Pipeline job: $PIPELINE_JOB_ID"
databricks bundle run gefs_pipeline $T $P --no-wait
echo "   Waiting for pipeline…"

while true; do
  STATE=$(databricks jobs list-runs --job-id "$PIPELINE_JOB_ID" $P --output json 2>/dev/null | \
    python3 -c "
import sys,json; d=json.load(sys.stdin)
r=d[0] if isinstance(d,list) else d.get('runs',[])[0]
tasks=r.get('tasks',[])
done=[t['task_key'] for t in tasks if t.get('state',{}).get('result_state','') == 'SUCCESS']
failed=[t['task_key'] for t in tasks if t.get('state',{}).get('result_state','') == 'FAILED']
lcs=r.get('state',{}).get('life_cycle_state','')
res=r.get('state',{}).get('result_state','')
print(f'{lcs}|{res}|done={done}|failed={failed}')
    " 2>/dev/null)
  LCS=$(echo "$STATE" | cut -d'|' -f1)
  RES=$(echo "$STATE" | cut -d'|' -f2)
  printf "\r   %s" "$STATE"
  if [[ "$LCS" == "TERMINATED" || "$LCS" == "INTERNAL_ERROR" ]]; then
    echo ""
    if [[ "$RES" == "SUCCESS" ]]; then
      echo "   ✓ Pipeline succeeded"
    else
      echo "   ✗ Pipeline FAILED"
      exit 1
    fi
    break
  fi
  sleep 30
done

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
APP_URL=$(databricks apps get gefs-explorer $P --output json 2>/dev/null | \
  python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('url','(deploy in progress)'))")

echo "╔══════════════════════════════════════════════════════╗"
echo "║  Installation complete                               ║"
echo "╠══════════════════════════════════════════════════════╣"
echo "║  App URL : $APP_URL"
echo "║"
echo "║  Next: run genie/setup_genie.py in Databricks, then"
echo "║  add GENIE_SPACE_ID to app/app.yaml and redeploy."
echo "╚══════════════════════════════════════════════════════╝"
