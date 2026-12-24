#!/usr/bin/env bash
# shellcheck disable=SC2016  # check() evals single-quoted conditions on purpose (late expansion)
# Offline test of archs/d2/control.sh against a fake, stateful `databricks` CLI
# (no network, no Databricks or Lakebase calls, no source writes):
#
#   archs/d2/tests/test-control-no-wake.sh [DIR]
#
# DIR (default archs/d2) is the directory holding control.sh; pass an installed
# bundle (archs/d2/install.sh, e.g. <state>/archs/D2) to test that copy, whose
# only git calls may be the bundled env.sh's `git -C <main checkout>`.
# control.sh always runs from /tmp, with a private SQLLB_STATE_DIR (the
# bundle's own ids.json is not touched).
#
# 1. No harness-facing command ever calls `databricks postgres get-synced-table`
#    (it connects to the Lakebase compute and wakes a suspended endpoint):
#    status, start, stop, stop-/start-apply, outage-start/-end, stop-/start-capture,
#    runmode (show, no-op, speed, default) and preflight, with an empty id cache.
#    Plus a static check that control.sh calls it only inside `status --tables`
#    and lib.sh / d2ctl.py never do.
# 2. `start` on an already running pipeline is decided from latest_updates, not
#    from the event log: an update older than START_GRACE_S whose flow-start
#    events are gone still returns at once with no list-pipeline-events call. A
#    young or UNHEALTHY update is checked from events since its creation only.
set -euo pipefail
d2="$(cd "${1:-$(dirname "$0")/..}" && pwd)"
bundle=false
[ ! -f "$d2/scripts/lib/env.sh" ] || bundle=true
real_git="$(command -v git)"
work="$(mktemp -d "${TMPDIR:-/tmp}/d2-control-test.XXXXXX")"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/state" "$work/fake"
calls="$work/calls.log" gitlog="$work/git.log"
: >"$calls"
: >"$gitlog"
LFC=11111111-0000-0000-0000-00000000lfc0
SYNC=22222222-0000-0000-0000-0000000sync0
EP=projects/sqllb-d2/branches/production/endpoints/ep-fake

# Fake pipeline state: <fake>/<id>.json (pipelines get) and <fake>/<id>.events.json.
old="$(date -u -v-2H +%Y-%m-%dT%H:%M:%S.000Z 2>/dev/null || date -u -d '-2 hours' +%Y-%m-%dT%H:%M:%S.000Z)"
for id in $LFC $SYNC; do
  jq -n --arg id "$id" --arg c "$old" '{pipeline_id: $id, state: "IDLE",
    latest_updates: [{update_id: "old-\($id[0:4])", state: "CANCELED", creation_time: $c}], spec: {}}' >"$work/fake/$id.json"
  echo '[]' >"$work/fake/$id.events.json"
done

cat >"$work/bin/databricks" <<'SHIM'
#!/usr/bin/env bash
# Fake Databricks CLI: logs every call, keeps pipeline state in $FAKE.
printf '%s\n' "$*" >>"$CALLS"
args=()
while [ $# -gt 0 ]; do
  case "$1" in --profile | -p | -o | --output) shift 2 ;; *) args+=("$1"); shift ;; esac
done
set -- "${args[@]}"
now() { date -u +%Y-%m-%dT%H:%M:%S.000Z; }
put() { local t; t="$(mktemp)"; jq "${@:2}" "$FAKE/$1.json" >"$t" && mv "$t" "$FAKE/$1.json"; }
start_update() { # $1 id: new RUNNING update + flow events (unless FAKE_NO_FLOW_EVENTS=1)
  local id="$1" u c
  u="upd-$RANDOM$RANDOM" c="$(now)"
  put "$id" --arg u "$u" --arg c "$c" '.state = "RUNNING" | .health = "HEALTHY"
    | .latest_updates = [{update_id: $u, state: "RUNNING", creation_time: $c}] + .latest_updates'
  if [ "${FAKE_NO_FLOW_EVENTS:-0}" != 1 ]; then
    jq -n --arg u "$u" --arg c "$c" --arg id "$id" '[("probe", "orders") as $t
      | (if $id | startswith("1111") then "cat.sqllb_d2.applier_cat_sqllb_d2_\($t)_cdc_flow"
         else "databricks_postgres_bench_\($t)_abc" end) as $f
      | {timestamp: $c, event_type: "flow_progress", origin: {update_id: $u, flow_name: $f},
         message: "Flow '\''\($f)'\'' is RUNNING."}]' >"$FAKE/$id.events.json"
  fi
  echo "{\"update_id\": \"$u\"}"
}
case "$1 $2" in
  "pipelines get") cat "$FAKE/$3.json" ;;
  "pipelines list-pipelines")
    case "$*" in
      *"Synced table:"*) echo "[{\"pipeline_id\": \"$SYNC\", \"name\": \"Synced table: sqllb_d2_lakebase.bench.probe x\"}]" ;;
      *) echo "[{\"pipeline_id\": \"$LFC\", \"name\": \"sqllb-bench-d2-lfc\"}]" ;;
    esac ;;
  "pipelines start-update") start_update "$3" ;;
  "pipelines stop") put "$3" '.state = "IDLE" | .health = null | .latest_updates[0].state = "CANCELED"'; echo '{}' ;;
  "pipelines update") # body file via --json @path; editing a continuous pipeline auto-starts an update
    body="$(printf '%s\n' "$@" | sed -n 's/^@//p')"
    put "$3" --slurpfile b "$body" '.spec = $b[0]'
    start_update "$3" >/dev/null; echo '{}' ;;
  "pipelines list-pipeline-events") cat "$FAKE/$3.events.json" ;;
  "postgres list-endpoints") echo "[{\"name\": \"$EP\", \"status\": {\"endpoint_type\": \"ENDPOINT_TYPE_READ_WRITE\"}}]" ;;
  "postgres get-endpoint") echo "{\"name\": \"$EP\", \"status\": {\"current_state\": \"IDLE\"}}" ;;
  "postgres get-synced-table") echo '{"status": {}}' ;;
  "account network-connectivity") echo '{"connection_state": "ESTABLISHED"}' ;;
  *) echo "UNHANDLED $*" >>"$CALLS"; exit 1 ;;
esac
SHIM
for tool in psql aws docker; do
  printf '#!/usr/bin/env bash\nprintf "%s %%s\\n" "$*" >>"$CALLS"; exit 1\n' "$tool" >"$work/bin/$tool"
done
# git: logged to git.log (the repo layout's env.sh uses it; a bundle must not), then the real one.
printf '#!/usr/bin/env bash\nprintf "git %%s\\n" "$*" >>"$GITLOG"\nexec "%s" "$@"\n' "$real_git" >"$work/bin/git"
chmod +x "$work/bin/"*

fail=0
check() { if eval "$2"; then echo "PASS  $1"; else echo "FAIL  $1"; fail=1; fi; }
ctl() { # ctl <args...>: run control.sh from /tmp with the fake CLI; sets rc, appends to calls.log
  set +e
  (cd /tmp && PATH="$work/bin:$PATH" CALLS="$calls" GITLOG="$gitlog" FAKE="$work/fake" LFC="$LFC" SYNC="$SYNC" EP="$EP" \
    SQLLB_STATE_DIR="$work/state" D2_WAIT_S="${WAIT:-60}" D2_POLL_S=1 \
    bash "$d2/control.sh" "$@" >"$work/out.json" 2>>"$work/err.log")
  rc=$?
  set -e
}
mark() { wc -l <"$calls" | tr -d ' '; }
since() { tail -n "+$(($1 + 1))" "$calls"; }
age_updates() { # make both pipelines' latest update 2 h old and drop their events
  for id in $LFC $SYNC; do
    jq --arg c "$old" '.latest_updates[0].creation_time = $c' "$work/fake/$id.json" >"$work/t" && mv "$work/t" "$work/fake/$id.json"
    echo '[]' >"$work/fake/$id.events.json"
  done
}

# --- 1. static: where get-synced-table may appear -------------------------
code_hits() { grep -n 'get-synced-table' "$1" | grep -v -E '^[0-9]+:[[:space:]]*#' || true; }
tables_from="$(grep -n 'if \[ "${1:-}" = --tables \]; then' "$d2/control.sh" | cut -d: -f1)"
tables_to="$(awk -v s="$tables_from" 'NR > s && /^  fi$/ {print NR; exit}' "$d2/control.sh")"
ctl_hits="$(code_hits "$d2/control.sh" | cut -d: -f1 | tr '\n' ' ')"
# shellcheck disable=SC2034  # read by the check() eval below
outside="$(for n in $ctl_hits; do if [ "$n" -lt "${tables_from:-0}" ] || [ "$n" -gt "${tables_to:-0}" ]; then echo "$n"; fi; done)"
check "static: control.sh calls get-synced-table only inside status --tables (lines $tables_from-$tables_to; calls at ${ctl_hits% })" \
  '[ -n "$tables_from" ] && [ -n "$ctl_hits" ] && [ -z "$outside" ]'
check "static: lib.sh and d2ctl.py never call get-synced-table" \
  '[ -z "$(code_hits "$d2/lib.sh")" ] && ! grep -q "get-synced-table" "$d2/d2ctl.py"'

# --- 2. every harness-facing command, from stopped, empty id cache ---------
ctl status
check "status from stopped: exit 3, Lakebase IDLE via get-endpoint" \
  '[ "$rc" = 3 ] && jq -e --arg s "$SYNC" ".lakebase.state == \"IDLE\" and .sync.pipeline_id == \$s" "$work/out.json" >/dev/null'
m="$(mark)"; ctl start
check "start from stopped: exit 0, one start-update per pipeline, waited on flow events" \
  '[ "$rc" = 0 ] && [ "$(since "$m" | grep -c "pipelines start-update")" = 2 ] && since "$m" | grep -q "list-pipeline-events"'
check "start: event reads are bounded (--filter timestamp >= update creation, --limit)" \
  '! since "$m" | grep "list-pipeline-events" | grep -v -q -E "filter timestamp >= .20[0-9-]+T.* --limit 1000"'
m="$(mark)"; ctl start
check "start again (young update): exit 0, no start-update, checked flow events" \
  '[ "$rc" = 0 ] && ! since "$m" | grep -q "start-update" && since "$m" | grep -q "list-pipeline-events"'

age_updates
m="$(mark)"; ctl start
check "start, already running for 2 h with no flow events left: exit 0 from latest_updates, no event read" \
  '[ "$rc" = 0 ] && ! since "$m" | grep -q -E "start-update|list-pipeline-events" && grep -q "already running: update" "$work/err.log"'
jq '.health = "UNHEALTHY"' "$work/fake/$LFC.json" >"$work/t" && mv "$work/t" "$work/fake/$LFC.json"
m="$(mark)"; WAIT=3 ctl start-capture
check "start-capture, UNHEALTHY old update with no RUNNING flows: falls back to events and fails (rc=$rc)" \
  '[ "$rc" != 0 ] && since "$m" | grep -q "list-pipeline-events"'
jq '.health = "HEALTHY"' "$work/fake/$LFC.json" >"$work/t" && mv "$work/t" "$work/fake/$LFC.json"

for c in outage-start outage-end stop-apply start-apply stop-capture start-capture "runmode" "runmode default"; do
  # shellcheck disable=SC2086  # "runmode default" splits into two args on purpose
  ctl $c
  check "$c: exit 0" '[ "$rc" = 0 ]'
done
ctl stop; check "stop: exit 0, both IDLE" '[ "$rc" = 0 ] && jq -e ".lfc.state == \"IDLE\" and .sync.state == \"IDLE\"" "$work/out.json" >/dev/null'
ctl runmode speed; check "runmode speed from stopped: exit 0, LFC left IDLE" '[ "$rc" = 0 ] && jq -e ".state == \"IDLE\"" "$work/fake/$LFC.json" >/dev/null'
ctl runmode default; check "runmode default from stopped: exit 0" '[ "$rc" = 0 ]'
ctl preflight; check "preflight: ran (exit $rc; aws/docker are stubbed to fail)" '[ "$rc" = 0 ] || [ "$rc" = 1 ]'
ctl status; check "status after stop: exit 3" '[ "$rc" = 3 ]'

check "no command above called get-synced-table" '! grep -q "get-synced-table" "$calls"'
check "no Postgres credential or psql" '! grep -q -E "generate-database-credential|^psql" "$calls"'
check "no unhandled CLI call" '! grep -q "^UNHANDLED" "$calls"'
if [ "$bundle" = true ]; then
  main_co="$(head -n 1 "$d2/scripts/lib/MAIN_CHECKOUT")"
  check "bundle ($d2): git only as the bundled env.sh's git -C $main_co ($(wc -l <"$gitlog" | tr -d ' ') calls)" \
    '[ -z "$(awk -v p="git -C $main_co " "index(\$0, p) != 1" "$gitlog")" ]'
  check "bundle: no file mentions sqllb-bench-worktrees, no repo pointer" \
    '[ -z "$(grep -r -l -F sqllb-bench-worktrees "$d2/control.sh" "$d2/lib.sh" "$d2/d2ctl.py" "$d2/scripts" 2>&1)" ] && [ ! -e "$d2/repo" ]'
fi

# --- 3. positive control ----------------------------------------------------
m="$(mark)"; ctl status --tables
check "control: status --tables does call get-synced-table" 'since "$m" | grep -q "get-synced-table"'

echo "fake CLI calls: $(wc -l <"$calls" | tr -d ' '), get-synced-table outside --tables: $(head -n "$m" "$calls" | grep -c get-synced-table || true)"
if [ "$fail" = 0 ]; then echo "ALL PASS"; else echo "FAILED"; sed 's/^/  err: /' "$work/err.log" | tail -30; exit 1; fi
