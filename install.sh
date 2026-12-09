#!/usr/bin/env bash
# install.sh — Full GEFS demo automated installation (zero human intervention)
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
[[ -z "$PROFILE" ]] && { echo "Usage: $0 --profile <PROFILE> [--target dev|prod]"; exit 1; }

P="--profile $PROFILE"
T="-t $TARGET"

# ── Helpers ───────────────────────────────────────────────────────────────────
log() { echo "[$(date '+%H:%M:%S')] $*"; }

wait_job() {
  local job_id="$1" label="$2"
  log "Waiting for $label (job $job_id)…"
  while true; do
    local state
    state=$(databricks jobs list-runs --job-id "$job_id" $P --output json 2>/dev/null | \
      python3 -c "
import sys,json; d=json.load(sys.stdin)
r=d[0]
print(r.get('state',{}).get('life_cycle_state','?')+'|'+r.get('state',{}).get('result_state',''))
      " 2>/dev/null)
    local lcs res
    lcs=$(echo "$state" | cut -d'|' -f1)
    res=$(echo "$state" | cut -d'|' -f2)
    printf "\r  %-40s  %s" "$label" "$state"
    if [[ "$lcs" == "TERMINATED" || "$lcs" == "INTERNAL_ERROR" ]]; then
      echo ""
      if [[ "$res" == "SUCCESS" ]]; then
        log "✓ $label succeeded"
        return 0
      else
        log "✗ $label FAILED (state=$res)"
        return 1
      fi
    fi
    sleep 15
  done
}

get_job_id() {
  local name_fragment="$1"
  databricks jobs list $P --output json 2>/dev/null | \
    python3 -c "
import sys,json,sys
d=json.load(sys.stdin)
jobs = d if isinstance(d,list) else d.get('jobs',[])
for j in jobs:
    if '$name_fragment' in (j.get('settings',{}).get('name','') or ''):
        print(j['job_id']); sys.exit(0)
print(''); sys.exit(1)
    " 2>/dev/null
}

echo ""
echo "╔══════════════════════════════════════════════════════╗"
echo "║  GEFS Forecast Demo — Automated Installation        ║"
echo "║  Profile : $PROFILE  Target : $TARGET               ║"
echo "╚══════════════════════════════════════════════════════╝"
echo ""

# ── Step 1: Deploy bundle ─────────────────────────────────────────────────────
log "[1/5] Deploying bundle…"
databricks bundle deploy $T $P
log "✓ Bundle deployed — jobs, app, permissions created"

# Resolve workspace file path for app source code
USER_EMAIL=$(databricks current-user me $P --output json 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin).get('userName',''))" 2>/dev/null)
BUNDLE_APP_PATH="/Workspace/Users/${USER_EMAIL}/.bundle/vitol-gefs-demo/${TARGET}/files/app"
log "  Deploying app source code from ${BUNDLE_APP_PATH}…"
databricks apps deploy gefs-explorer --source-code-path "$BUNDLE_APP_PATH" $P 2>&1 | \
  grep -E "deploy|error|Error|started|success" | head -5 || true
# Start the app (deploy stops it; start is required after deploy)
log "  Starting app…"
databricks apps start gefs-explorer $P > /dev/null 2>&1 || true
echo ""

# Resolve job IDs after deploy
DATA_INIT_JOB=$(get_job_id "GEFS Data Init")
PIPELINE_JOB=$(get_job_id "GEFS Forecast Pipeline")
GENIE_JOB=$(get_job_id "GEFS Genie Setup")
E2E_JOB=$(get_job_id "GEFS E2E Tests")
log "Job IDs: data_init=$DATA_INIT_JOB  pipeline=$PIPELINE_JOB  genie=$GENIE_JOB  e2e=$E2E_JOB"

# ── Step 2: Data Init (GRIB2 → UC Volume) ────────────────────────────────────
log "[2/5] Running data init (GRIB2 → UC Volume, idempotent)…"
databricks jobs run-now --job-id "$DATA_INIT_JOB" $P > /dev/null 2>&1 || \
  databricks bundle run gefs_data_init $T $P --no-wait > /dev/null 2>&1
wait_job "$DATA_INIT_JOB" "data_init" || {
  log "Data init failed. Trying local fallback…"
  if command -v python3 &>/dev/null && python3 -c "import cfgrib" 2>/dev/null; then
    python3 local_ingest/convert_gefs_local.py --profile "$PROFILE"
  else
    echo ""
    echo "ERROR: data_init job failed and cfgrib not available locally."
    echo "To fix: install cfgrib locally (brew install eccodes && pip install cfgrib)"
    echo "then run: python local_ingest/convert_gefs_local.py --profile $PROFILE"
    exit 1
  fi
}

# ── Step 3: Pipeline (Delta tables + validation) ──────────────────────────────
log "[3/5] Running pipeline (countries → grid map → stats → validate)…"
databricks bundle run gefs_pipeline $T $P --no-wait > /dev/null 2>&1
wait_job "$PIPELINE_JOB" "pipeline" || { log "Pipeline failed — check run output"; exit 1; }

# ── Step 4: Genie Setup ───────────────────────────────────────────────────────
log "[4/5] Setting up Genie Space…"
databricks bundle run gefs_genie_setup $T $P --no-wait > /dev/null 2>&1
wait_job "$GENIE_JOB" "genie_setup" || log "WARN: Genie setup failed — app will show warning"

# ── Step 5: E2E Tests ─────────────────────────────────────────────────────────
log "[5/5] Running E2E tests…"
databricks bundle run gefs_e2e_test $T $P --no-wait > /dev/null 2>&1
wait_job "$E2E_JOB" "e2e_test" || { log "E2E tests FAILED — check test output"; exit 1; }

# ── Patch app.yaml with actual DATA_INIT_JOB_ID and redeploy app ─────────────
log "Patching app.yaml with DATA_INIT_JOB_ID=$DATA_INIT_JOB…"
sed -i.bak "s/DATA_INIT_JOB_ID.*/DATA_INIT_JOB_ID\n    value: \"$DATA_INIT_JOB\"/" app/app.yaml 2>/dev/null || true
# Redeploy just the app with updated env var
databricks bundle deploy $T $P > /dev/null 2>&1
log "✓ App redeployed with job IDs"

# ── Summary ───────────────────────────────────────────────────────────────────
APP_URL=$(databricks apps get gefs-explorer $P --output json 2>/dev/null | \
  python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('url','(deploying)'))" 2>/dev/null)

echo ""
echo "╔══════════════════════════════════════════════════════╗"
echo "║  Installation complete ✓                            ║"
echo "╠══════════════════════════════════════════════════════╣"
echo "║  App   : $APP_URL"
echo "║  E2E   : PASS (all checks)"
echo "║  Jobs  : pipeline=$PIPELINE_JOB  data_init=$DATA_INIT_JOB"
echo "╚══════════════════════════════════════════════════════╝"
