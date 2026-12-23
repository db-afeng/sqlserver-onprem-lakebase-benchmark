#!/usr/bin/env bash
# D5 smoke test wrapper: loads secrets from the main checkout's .env into the environment
# (never argv) and runs archs/d5/tools/smoke.py in the D5 venv.
#
#   archs/d5/smoke.sh source    [--n 5]   # I/U/D on bench_cdc dbo.probe + dbo.orders -> Lakebase, per-hop timing
#   archs/d5/smoke.sh synthetic [--n 3]   # same, events written straight to Zerobus (no SQL Server)
#   archs/d5/smoke.sh reconcile           # source vs Lakebase row sets
#   archs/d5/smoke.sh venv                # create/refresh the venv (<state>/venvs/d5)
#
# Load etiquette (build-task-common.md): source writes stay <= 50 rows; <= 10 if RUN_IN_PROGRESS exists.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../../scripts/lib/env.sh
. "$HERE/../../scripts/lib/env.sh"
# shellcheck source=lib.sh
. "$HERE/lib.sh"
D5_CMD="smoke"

if [ "${1:-}" = venv ] || [ ! -x "$D5_VENV/bin/python" ]; then
  uv venv -q --allow-existing --python 3.12 "$D5_VENV"
  uv pip install -q --python "$D5_VENV/bin/python" databricks-sdk databricks-zerobus-ingest-sdk "psycopg[binary]" pymssql
  [ "${1:-}" = venv ] && exit 0
fi

mode="${1:?usage: smoke.sh source|synthetic|reconcile|venv [--n N]}"
shift
if [ "$mode" = source ] && [ -e "$SQLLB_STATE_DIR/RUN_IN_PROGRESS" ]; then
  d5_log "RUN_IN_PROGRESS exists: limiting to --n 1 (4 rows)"
  set -- "$@" --n 1
fi
env_load MSSQL_BENCH_WRITER_PASSWORD MSSQL_BENCH_READER_PASSWORD LAKEBASE_D5_HOST LAKEBASE_D5_PROBE_USER LAKEBASE_D5_PROBE_PASSWORD \
  DATABRICKS_SP_CLIENT_ID DATABRICKS_SP_CLIENT_SECRET
export SQLLB_STATE_DIR DBX_PROFILE WAREHOUSE_ID
exec "$D5_VENV/bin/python" -I "$HERE/tools/smoke.py" "$mode" "$@"
