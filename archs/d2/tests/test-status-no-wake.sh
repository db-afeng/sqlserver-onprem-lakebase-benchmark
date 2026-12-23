#!/usr/bin/env bash
# shellcheck disable=SC2016  # check() evals single-quoted conditions on purpose (late expansion)
# Review item B1: plain `control.sh status` must never call `databricks postgres
# get-synced-table` (it wakes a suspended Lakebase endpoint), even when the ID
# cache is empty.
#
#   archs/d2/tests/test-status-no-wake.sh
#
# Runs control.sh status against a fresh, empty SQLLB_STATE_DIR (no ids.json, no
# outputs) with a `databricks` shim first on PATH that logs every call. The shim
# answers get-synced-table / generate-database-credential itself (fake JSON) and
# never forwards them, so even the positive control can't wake Lakebase. psql is
# shimmed to fail. Read-only otherwise: the real CLI only serves pipelines and
# endpoint reads.
set -euo pipefail
d2="$(cd "$(dirname "$0")/.." && pwd)"
real_dbx="$(command -v databricks)"
work="$(mktemp -d "${TMPDIR:-/tmp}/d2-status-test.XXXXXX")"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/state"
calls="$work/calls.log"
: >"$calls"

cat >"$work/bin/databricks" <<SHIM
#!/usr/bin/env bash
printf '%s\n' "\$*" >>"$calls"
case " \$* " in
  *" get-synced-table "* | *" generate-database-credential "*) echo '{"status": {}}'; exit 0 ;;
esac
exec "$real_dbx" "\$@"
SHIM
cat >"$work/bin/psql" <<SHIM
#!/usr/bin/env bash
printf 'psql %s\n' "\$*" >>"$calls"; exit 1
SHIM
chmod +x "$work/bin/databricks" "$work/bin/psql"

fail=0
check() { if eval "$2"; then echo "PASS  $1"; else echo "FAIL  $1"; fail=1; fi; }
run_status() {
  : >"$calls"
  set +e
  PATH="$work/bin:$PATH" SQLLB_STATE_DIR="$work/state" bash "$d2/control.sh" status "$@" >"$work/out.json" 2>"$work/err.log"
  rc=$?
  set -e
}

# 1. empty cache: no ids.json, no outputs -> sync id from the pipeline list
run_status
check "empty cache: status exits 0 or 3 (rc=$rc)" '[ "$rc" = 0 ] || [ "$rc" = 3 ]'
check "empty cache: no get-synced-table call" '! grep -q "get-synced-table" "$calls"'
check "empty cache: no Postgres credential / psql" '! grep -q -E "generate-database-credential|^psql" "$calls"'
check "empty cache: sync pipeline id resolved from the pipeline list" \
  'jq -e ".sync.pipeline_id != null" "$work/out.json" >/dev/null && grep -q "list-pipelines --filter name LIKE .Synced table:" "$calls"'
check "empty cache: status JSON has no synced-table states" 'jq -e ".sync.tables.probe == null" "$work/out.json" >/dev/null'
sync_id="$(jq -r .sync.pipeline_id "$work/out.json")"
cp "$calls" "$work/case1-calls.log"

# 2. ids.json empty, only <state>/outputs/arch-d2-runtime.json -> no pipeline list lookup for sync
rm -rf "$work/state"/* && mkdir -p "$work/state/outputs"
jq -n --arg s "$sync_id" '{sync_pipeline_id: $s}' >"$work/state/outputs/arch-d2-runtime.json"
run_status
check "outputs only: no get-synced-table call" '! grep -q "get-synced-table" "$calls"'
check "outputs only: sync id taken from outputs (no synced-table list lookup)" \
  '! grep -q "Synced table:" "$calls" && [ "$(jq -r .sync.pipeline_id "$work/out.json")" = "$sync_id" ]'

# 3. positive control: the shim does see get-synced-table when status is asked for --tables
run_status --tables
check "control: status --tables is the only path that calls get-synced-table" 'grep -q "get-synced-table" "$calls"'

echo "databricks/psql calls made by plain status with an empty cache (case 1):"
sed 's/^/  /' "$work/case1-calls.log"
if [ "$fail" = 0 ]; then echo "ALL PASS"; else echo "FAILED"; exit 1; fi
