#!/usr/bin/env bash
# Install D4's self-contained control bundle (docs/02 §10 "Installed control bundles").
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
STATE_DIR="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
MAIN_CHECKOUT="/Users/alex.feng/Documents/db-projects/sqlserver-onprem-lakebase-benchmark"
state_arg=false
main_arg=false

log() { printf '[d4-install] %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --state) STATE_DIR="${2:?--state DIR}"; state_arg=true; shift 2 ;;
    --main-checkout) MAIN_CHECKOUT="${2:?--main-checkout DIR}"; main_arg=true; shift 2 ;;
    *) echo "usage: $0 [--state DIR] [--main-checkout DIR]" >&2; exit 2 ;;
  esac
done

src_git=false
top="$(git -C "$REPO" rev-parse --show-toplevel 2>/dev/null || true)"
if [ -n "$top" ] && [ "$(cd "$top" 2>/dev/null && pwd -P)" = "$(cd "$REPO" && pwd -P)" ]; then
  src_git=true
fi
if [ "$src_git" != true ]; then
  [ "$state_arg" = true ] || die "$REPO is not a git checkout top level; pass --state DIR"
  [ "$main_arg" = true ] || die "$REPO is not a git checkout top level; pass --main-checkout DIR"
fi

[ -d "$STATE_DIR" ] || die "state dir $STATE_DIR not found"
[ -d "$MAIN_CHECKOUT" ] || die "main checkout $MAIN_CHECKOUT not found"
STATE_DIR="$(cd "$STATE_DIR" && pwd)"
MAIN_CHECKOUT="$(cd "$MAIN_CHECKOUT" && pwd)"
case "$MAIN_CHECKOUT" in *sqllb-bench-worktrees*) die "main checkout must not be under sqllb-bench-worktrees: $MAIN_CHECKOUT" ;; esac

busy() {
  local f
  for f in "$STATE_DIR/RUN_IN_PROGRESS" "$STATE_DIR"/*_WINDOW; do
    [ ! -e "$f" ] || { echo "${f##*/}"; return 0; }
  done
  return 1
}
if b="$(busy)"; then die "$STATE_DIR/$b exists: wait until no run or build window is open, then install"; fi

dest="$STATE_DIR/archs/D4"
mkdir -p "$dest"
lock="$dest/.install.lock"
(set -C && : >"$lock") 2>/dev/null || die "$lock exists: another install is running"
root="" tmpf=""
cleanup() {
  [ -z "$tmpf" ] || rm -f "$tmpf"
  [ -z "$root" ] || rm -rf "$root"
  rm -f "$lock"
}
trap cleanup EXIT

root="$(mktemp -d "${TMPDIR:-/tmp}/d4-install.XXXXXX")"
stage="$root/bundle"
mkdir -p "$stage"

FILES=(d4_logic.py pg_connection.py streaming_job.py harness.yaml harness-trigger-sweep.yaml runbook.md MANIFEST control.sh)
SOURCES=(archs/d4/control.sh archs/d4/d4_logic.py archs/d4/pg_connection.py archs/d4/streaming_job.py archs/d4/harness.yaml archs/d4/harness-trigger-sweep.yaml archs/d4/runbook.md)
mode_of() { case "$1" in control.sh | streaming_job.py) echo 755 ;; *) echo 644 ;; esac; }

for f in control.sh d4_logic.py pg_connection.py streaming_job.py harness.yaml harness-trigger-sweep.yaml runbook.md; do
  cp "$HERE/$f" "$stage/$f"
done

bash -n "$stage/control.sh"
python3 -I -m py_compile "$stage/d4_logic.py" "$stage/pg_connection.py" "$stage/streaming_job.py"

validator="$STATE_DIR/tools/validate-harness-config.sh"
if [ -x "$validator" ]; then
  bash "$validator" "$stage/harness.yaml" >/dev/null
  bash "$validator" "$stage/harness-trigger-sweep.yaml" >/dev/null
else
  log "WARNING: $validator not found; harness configs not validated"
fi

commit=unknown ref=unknown dirty=unknown dirty_files=""
if [ "$src_git" = true ]; then
  commit="$(git -C "$REPO" rev-parse --verify -q HEAD || echo unknown)"
  ref="$(git -C "$REPO" rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
  dirty_files="$(git -C "$REPO" status --porcelain -- "${SOURCES[@]}" | awk '{print $NF}' | paste -sd' ' -)"
  if [ -n "$dirty_files" ]; then dirty=true; else dirty=false; fi
fi

{
  echo "arch: D4"
  echo "installed_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "installer: archs/d4/install.sh"
  echo "source_ref: $ref"
  echo "source_commit: $commit"
  echo "source_dirty: $dirty${dirty_files:+ ($dirty_files)}"
  echo "main_checkout: $MAIN_CHECKOUT"
  (cd "$stage" && shasum -a 256 control.sh d4_logic.py pg_connection.py streaming_job.py harness.yaml harness-trigger-sweep.yaml runbook.md)
} >"$stage/MANIFEST"

for f in "${FILES[@]}"; do chmod "$(mode_of "$f")" "$stage/$f"; done

grep_out="$root/grep-stage.out"
grep_err="$root/grep-stage.err"
set +e
grep -rF sqllb-bench-worktrees "$stage" >"$grep_out" 2>"$grep_err"
grep_rc=$?
set -e
case "$grep_rc" in
  0) die "bundle file(s) mention sqllb-bench-worktrees: $(cat "$grep_out")" ;;
  1) ;;
  *) die "grep failed while checking staged bundle (rc=$grep_rc): $(cat "$grep_err")" ;;
esac

run_status() {
  local out rc=0
  out="$(cd /tmp && env SQLLB_STATE_DIR="$STATE_DIR" "$1/control.sh" status)" || rc=$?
  case "$rc" in 0 | 3) printf '%s\n' "$out" ;; *) die "$1/control.sh status failed (rc=$rc): $out" ;; esac
}
run_status "$stage" >/dev/null

for f in "${FILES[@]}"; do
  tmpf="$(mktemp "$dest/.$(basename "$f").install.XXXXXX")"
  cp "$stage/$f" "$tmpf"
  chmod "$(mode_of "$f")" "$tmpf"
  mv -f "$tmpf" "$dest/$f"
  tmpf=""
done

(cd "$dest" && grep -E '^[0-9a-f]{64}  ' MANIFEST | shasum -a 256 -c --status) || die "installed files don't match $dest/MANIFEST"
grep_out="$root/grep-installed.out"
grep_err="$root/grep-installed.err"
set +e
grep -rF sqllb-bench-worktrees "$dest"/{control.sh,d4_logic.py,pg_connection.py,streaming_job.py,harness.yaml,harness-trigger-sweep.yaml,runbook.md,MANIFEST} >"$grep_out" 2>"$grep_err"
grep_rc=$?
set -e
case "$grep_rc" in
  0) die "installed bundle file(s) mention sqllb-bench-worktrees: $(cat "$grep_out")" ;;
  1) ;;
  *) die "grep failed while checking installed bundle (rc=$grep_rc): $(cat "$grep_err")" ;;
esac

log "installed $dest from $ref $commit (dirty: $dirty); .env: $MAIN_CHECKOUT/.env"
log "status of the installed bundle, run from /tmp:"
run_status "$dest"
sed 's/^/  /' "$dest/MANIFEST"
