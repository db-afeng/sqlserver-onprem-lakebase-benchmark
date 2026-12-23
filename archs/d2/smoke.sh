#!/usr/bin/env bash
# Arch D2 smoke test (I/U/D on bench_ct dbo.probe + dbo.orders, timed per hop).
#   archs/d2/smoke.sh [--probes 5] [--orders 3] [--label default] [--spacing 3]
# Writes (probes + orders) x 3 rows to SQL Server (contract: <= 50 in total for smoke
# tests, <= 10 while RUN_IN_PROGRESS exists). Result JSON in <state>/archs/D2/.
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

LB_ENDPOINT="$(lb_endpoint_name)"
D2_RUN_MODE="$(python3 -I "$D2_DIR/d2ctl.py" run-mode)"
export LB_ENDPOINT D2_RUN_MODE ENV_FILE SQLLB_STATE_DIR
exec uv run --quiet --no-project --with 'psycopg[binary]>=3.2,<4' python -I "$D2_DIR/smoke.py" "$@"
