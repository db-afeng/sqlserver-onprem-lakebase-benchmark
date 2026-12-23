#!/usr/bin/env bash
# Wrapper for smoke.py: loads only the needed credentials from the main
# checkout's .env into the environment (never argv, never printed) and runs it
# with throwaway deps via uv. Enforces the load etiquette from the build
# contract: <= 50 source rows per smoke, <= 10 while RUN_IN_PROGRESS exists.
#
#   archs/x1/smoke.sh iud [--n 5]
#   archs/x1/smoke.sh write --n 2 --tag sink-outage --out /tmp/w.json
#   archs/x1/smoke.sh verify /tmp/w.json
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../../scripts/lib/env.sh
. "$HERE/../../scripts/lib/env.sh"

if [ -e "$SQLLB_STATE_DIR/RUN_IN_PROGRESS" ] && [ "${1:-}" = iud ]; then
  n=5
  for ((i = 2; i <= $#; i++)); do [ "${!i}" = --n ] && { j=$((i + 1)); n="${!j}"; }; done
  if [ $((n * 6)) -gt 10 ]; then
    echo "RUN_IN_PROGRESS exists: iud --n $n would write $((n * 6)) rows (limit 10); use --n 1" >&2
    exit 1
  fi
fi

env_load MSSQL_BENCH_WRITER_PASSWORD LAKEBASE_X1_HOST LAKEBASE_X1_PROBE_USER LAKEBASE_X1_PROBE_PASSWORD
env_require MSSQL_BENCH_WRITER_PASSWORD LAKEBASE_X1_HOST LAKEBASE_X1_PROBE_PASSWORD

# pollinginterval in effect (bench_reader can't read msdb): the foundation's capture marker.
marker="$SQLLB_STATE_DIR/outputs/onprem-capture-restored.json"
[ -f "$marker" ] || marker="$SQLLB_STATE_DIR/outputs/onprem.json"
SMOKE_POLLINGINTERVAL_S="$(jq -r '([.cdc_jobs[]? | select(.job_type == "capture") | .pollinginterval] | first) // .sqlserver.bench_cdc.capture_job_pollinginterval_s // empty' "$marker" 2>/dev/null || true)"
SMOKE_POLLINGINTERVAL_SOURCE="$(basename "$marker") ($(jq -r '.measured_utc // .recorded_utc // "?"' "$marker" 2>/dev/null))"
export SMOKE_POLLINGINTERVAL_S SMOKE_POLLINGINTERVAL_SOURCE

exec uv run --quiet --no-project --python 3.12 --with 'pymssql>=2.3,<3' --with 'psycopg[binary]==3.*' \
  python -I "$HERE/smoke.py" "$@"
