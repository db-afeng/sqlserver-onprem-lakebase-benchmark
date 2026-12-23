#!/usr/bin/env bash
# Run a bounded D4 smoke and write JSON under results/D4/smoke/<date>/.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../../scripts/lib/env.sh
. "$HERE/../../scripts/lib/env.sh"

env_load MSSQL_BENCH_WRITER_PASSWORD MSSQL_SA_PASSWORD LAKEBASE_D4_HOST LAKEBASE_D4_PROBE_USER LAKEBASE_D4_PROBE_PASSWORD
env_require MSSQL_BENCH_WRITER_PASSWORD MSSQL_SA_PASSWORD LAKEBASE_D4_HOST LAKEBASE_D4_PROBE_PASSWORD

cmd="${1:-iud}"
shift || true
trigger_label="${D4_TRIGGER:-1s}"
out_dir="${D4_SMOKE_OUT_DIR:-$SQLLB_REPO_ROOT/results/D4/smoke/$(date -u +%Y%m%d)}"
mkdir -p "$out_dir"
PYTHON_BIN=(python3)
if [ -x "$SQLLB_REPO_ROOT/.venv/bin/python" ] && "$SQLLB_REPO_ROOT/.venv/bin/python" -c 'import psycopg, pymssql' >/dev/null 2>&1; then
  PYTHON_BIN=("$SQLLB_REPO_ROOT/.venv/bin/python")
elif command -v pyenv >/dev/null 2>&1 && PYENV_VERSION=databricks-ai-dev-env python -c 'import psycopg, pymssql' >/dev/null 2>&1; then
  PYTHON_BIN=(env PYENV_VERSION=databricks-ai-dev-env python)
fi

case "$cmd" in
  iud)
    out="$out_dir/iud-${trigger_label// /}-$(date -u +%H%M%SZ).json"
    "${PYTHON_BIN[@]}" "$HERE/smoke.py" iud --trigger-label "$trigger_label" "$@" | tee "$out"
    ;;
  write)
    out="$out_dir/restart-write-$(date -u +%H%M%SZ).json"
    "${PYTHON_BIN[@]}" "$HERE/smoke.py" write --out "$out" "$@" | tee "$out.tmp"
    mv "$out.tmp" "$out.result.json"
    printf '%s\n' "$out"
    ;;
  verify)
    out="$out_dir/restart-verify-$(date -u +%H%M%SZ).json"
    "${PYTHON_BIN[@]}" "$HERE/smoke.py" verify "$@" | tee "$out"
    ;;
  *)
    echo "usage: $0 {iud|write|verify} ..." >&2
    exit 64
    ;;
esac

