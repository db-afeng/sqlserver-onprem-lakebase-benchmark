#!/usr/bin/env bash
# Arch D2 smoke test (I/U/D on bench_ct dbo.probe + dbo.orders, timed per hop).
#   archs/d2/smoke.sh [--probes 5] [--orders 3] [--variant default|speed] [--spacing 3]
#   archs/d2/smoke.sh --convert <legacy smoke JSON> --variant default|speed     (no source writes)
# Writes (probes + orders) x 3 rows to SQL Server (contract: <= 50 in total for smoke
# tests, <= 10 while RUN_IN_PROGRESS exists). Results (contract §9) go to
# <state>/results/D2/smoke/<run_id>/ and <repo>/results/D2/smoke/<run_id>/.
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

LB_ENDPOINT="$(lb_endpoint_name)"
D2_RUN_MODE="$(python3 -I "$D2_DIR/d2ctl.py" run-mode)"
D2_LFC_PIPELINE_ID="$(ids_get lfc_pipeline_id)"
[ -n "$D2_LFC_PIPELINE_ID" ] || D2_LFC_PIPELINE_ID="$(lfc_pipeline_id)"
export LB_ENDPOINT D2_RUN_MODE D2_LFC_PIPELINE_ID ENV_FILE SQLLB_STATE_DIR
exec uv run --quiet --no-project --with 'psycopg[binary]>=3.2,<4' python -I "$D2_DIR/smoke.py" \
  --repo-results "$(cd "$D2_DIR/../.." && pwd)/results" "$@"
