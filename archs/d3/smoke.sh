#!/usr/bin/env bash
# Wrapper for smoke.py: loads only the needed credentials from the main checkout's .env into the
# environment (never argv, never printed) and runs it with throwaway deps via uv. Enforces the load
# etiquette from the build contract: <= 50 source rows per smoke, <= 10 while RUN_IN_PROGRESS exists.
# Needs CAPTURE-MSK and D3 running. Solo smoke (not a G1 run): D3_ALLOW_CAPTURE_START=1 archs/d3/control.sh start,
# and stop the capture again afterwards.
#
#   archs/d3/smoke.sh iud [--n 5] [--jitter 5] [--compare-native]
#   archs/d3/smoke.sh write --n 2 --tag stop-start --out /tmp/w.json
#   archs/d3/smoke.sh verify /tmp/w.json
#   archs/d3/smoke.sh reconcile
#   archs/d3/smoke.sh hops RESULT.json LOGDIR
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../../scripts/lib/env.sh
. "$HERE/../../scripts/lib/env.sh"

rows=0
case "${1:-}" in
  iud | write)
    n=$([ "$1" = iud ] && echo 5 || echo 2)
    for ((i = 2; i <= $#; i++)); do [ "${!i}" = --n ] && { j=$((i + 1)); n="${!j}"; }; done
    if [ "$1" = iud ]; then rows=$((n * 6)); else rows=$((n + 1)); fi
    ;;
esac
limit=50
[ -e "$SQLLB_STATE_DIR/RUN_IN_PROGRESS" ] && limit=10
if [ "$rows" -gt "$limit" ]; then
  echo "$1 would write $rows source rows (limit $limit$([ "$limit" = 10 ] && echo ': RUN_IN_PROGRESS exists'))" >&2
  exit 1
fi

env_load MSSQL_BENCH_WRITER_PASSWORD MSSQL_SA_PASSWORD LAKEBASE_D3_HOST LAKEBASE_D3_PROBE_USER LAKEBASE_D3_PROBE_PASSWORD
env_require MSSQL_BENCH_WRITER_PASSWORD MSSQL_SA_PASSWORD LAKEBASE_D3_HOST LAKEBASE_D3_PROBE_PASSWORD

exec uv run --quiet --no-project --python 3.12 --with 'pymssql>=2.3,<3' --with 'psycopg[binary]==3.*' \
  python -I "$HERE/smoke.py" "$@"
