#!/usr/bin/env bash
set -euo pipefail

# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

# These tests exercise only the shared-source marker logic. Any accidental
# attempt to touch AWS, Docker, or sqlcmd should fail immediately.
for c in aws docker sqlcmd; do
  case "$c" in
    aws) marker=AWS ;;
    docker) marker=DOCKER ;;
    sqlcmd) marker=SQLCMD ;;
  esac
  cat >"$SHIMS/$c" <<EOF
#!/bin/bash
touch "\$CAPTURE/${marker}_CALLED"
echo "unexpected $c call: \$*" >&2
exit 99
EOF
  chmod +x "$SHIMS/$c"
done

prefix="$REPO/archs/x3/.control-prefix-test.$$"
trap 'rm -f "$prefix"; rm -rf "$T"' EXIT
awk 'index($0, "case \"${1:-status}\"") == 1 {exit} {print}' \
  "$REPO/archs/x3/control.sh" >"$prefix"

run_marker_case() {
  local name="$1" marker="$2" smoke="$3"
  rm -rf "$SQLLB_STATE_DIR"
  mkdir -p "$SQLLB_STATE_DIR/archs/X3" "$SQLLB_STATE_DIR/outputs"
  if [ "$marker" != "__missing__" ]; then
    printf '%s\n' "$marker" >"$SQLLB_STATE_DIR/RUN_IN_PROGRESS"
  fi
  run env \
    SQLLB_STATE_DIR="$SQLLB_STATE_DIR" \
    X3_BUILD_SMOKE="$smoke" \
    X3_WINDOW_WAIT_SECONDS=1 \
    bash -c '. "$0"; acquire_x3_window_if_needed' "$prefix"
  printf '%s\n' "$RC" >"$CAPTURE/$name.rc"
  printf '%s\n' "$OUT" >"$CAPTURE/$name.out"
}

run_marker_case accepts_upper_x3 '{"arch":"X3"}' 0
expect "RUN_IN_PROGRESS arch X3 is accepted" test "$(cat "$CAPTURE/accepts_upper_x3.rc")" -eq 0

run_marker_case accepts_lower_x3 '{"arch":"x3"}' 0
expect "RUN_IN_PROGRESS arch x3 is accepted" test "$(cat "$CAPTURE/accepts_lower_x3.rc")" -eq 0

run_marker_case refuses_d4 '{"arch":"D4"}' 0
expect "RUN_IN_PROGRESS arch D4 is refused" test "$(cat "$CAPTURE/refuses_d4.rc")" -ne 0

run_marker_case refuses_g1 '{"arch":"G1"}' 0
expect "RUN_IN_PROGRESS arch G1 is refused" test "$(cat "$CAPTURE/refuses_g1.rc")" -ne 0

run_marker_case refuses_d4_free_text '{"arch":"D4","note":"x3 appears in free text"}' 0
expect "D4 marker mentioning x3 in free text is refused" test "$(cat "$CAPTURE/refuses_d4_free_text.rc")" -ne 0

run_marker_case refuses_non_json 'not-json mentioning x3' 0
expect "non-JSON RUN_IN_PROGRESS marker is refused" test "$(cat "$CAPTURE/refuses_non_json.rc")" -ne 0

run_marker_case missing_no_smoke __missing__ 0
expect "missing marker without smoke flag is refused" test "$(cat "$CAPTURE/missing_no_smoke.rc")" -ne 0

run_marker_case missing_smoke __missing__ 1
expect "missing marker with smoke flag is accepted" test "$(cat "$CAPTURE/missing_smoke.rc")" -eq 0
expect "smoke path creates X3 window" test -f "$SQLLB_STATE_DIR/X3_PROOF_WINDOW"
expect "smoke X3 window records a PID" jq -e '.pid | type == "number"' "$SQLLB_STATE_DIR/X3_PROOF_WINDOW" >/dev/null

expect "marker checks do not call AWS" test ! -e "$CAPTURE/AWS_CALLED"
expect "marker checks do not call Docker" test ! -e "$CAPTURE/DOCKER_CALLED"
expect "marker checks do not call sqlcmd" test ! -e "$CAPTURE/SQLCMD_CALLED"

: >"$ARGV_LOG"
rm -f "$CAPTURE"/*_CALLED
mkdir -p "$SQLLB_STATE_DIR/outputs"
cat >"$SQLLB_STATE_DIR/outputs/arch-x3.json" <<'JSON'
{
  "replication_instance_id": {"value": "sqllb-bench-x3"},
  "replication_instance_arn": {"value": "arn:aws:dms:us-west-2:123456789012:rep:sqllb-bench-x3"},
  "replication_task_arns": {"value": {"lowlat": "arn:aws:dms:us-west-2:123456789012:task:lowlat", "batch": "arn:aws:dms:us-west-2:123456789012:task:batch"}}
}
JSON
run env SQLLB_STATE_DIR="$SQLLB_STATE_DIR" "$REPO/archs/x3/control.sh" status
expect "status propagates AWS failure as non-zero" test "$RC" -ne 0
expect "status failure emits error JSON" has '"error":"status failed"'
expect "status failure did not touch Docker" test ! -e "$CAPTURE/DOCKER_CALLED"
expect "status failure did not touch sqlcmd" test ! -e "$CAPTURE/SQLCMD_CALLED"

finish
