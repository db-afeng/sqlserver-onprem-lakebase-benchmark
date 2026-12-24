#!/usr/bin/env bash
# Install arch D3's control bundle (contract §10, "Installed control bundles"). The harness runs
# <state>/archs/D3/control.sh with cwd <state>/archs/D3 and calls its `stop` at the start of every other
# architecture's run. D3's control.sh is self-contained: it reads only <state> (outputs/arch-d3.json,
# archs/CAPTURE-MSK/control.sh) and the databricks/jq CLIs, never .env or a checkout, so the bundle is:
#
#   <state>/archs/D3/control.sh     archs/d3/control.sh
#   <state>/archs/D3/harness.yaml   archs/d3/harness.yaml
#   <state>/archs/D3/runbook.md     archs/d3/runbook.md
#   <state>/archs/D3/MANIFEST       source ref, commit, dirty flag, sha256 of each file above
#
#   archs/d3/install.sh [--state DIR]
#
# --state defaults to SQLLB_STATE_DIR, else control.sh's own default state dir. Provenance comes from git
# only when this tree is a git checkout's top level; from an export or copy MANIFEST records `unknown`.
# Refuses while <state>/RUN_IN_PROGRESS or any <state>/*_WINDOW exists. Stages the bundle in a private temp
# dir and checks it there: bash -n, the harness validator on harness.yaml, `grep -rF` for the worktrees
# directory name (fails closed: only grep's exit 1 counts as no match), and the staged `status` from /tmp.
# Then replaces each file by writing a temp copy next to it and renaming it into place (control.sh last; a
# running control.sh keeps reading its old file), checks the installed files against MANIFEST and for the
# worktrees name again, and runs the installed `status` from /tmp (exit 0 running or 3 stopped/paused;
# status reads Lakebase only through get-endpoint, which never wakes it). Leaves runtime files alone.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
DEFAULT_STATE=/Users/alex.feng/Documents/db-projects/sqllb-bench-state # = control.sh's STATE_DIR default
GUARD="sqllb-bench-""worktrees" # split so that this file can mention it without matching itself

log() { printf '[d3-install] %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# check_guard WHAT DIR PATH...: die if a file under DIR mentions $GUARD. Fails closed: grep exit 1 is the only
# "no match"; 0 (a match) and anything else (2 = error, e.g. an unreadable file, a missing grep, or a failed
# cd, mapped to 3) abort the install.
check_guard() {
  local what="$1" dir="$2" out rc=0
  shift 2
  out="$(cd "$dir" 2>/dev/null || exit 3; grep -rlF -- "$GUARD" "$@")" || rc=$?
  case "$rc" in
    1) ;;
    0) die "$what file(s) mention $GUARD: $(printf '%s\n' "$out" | paste -sd' ' -)" ;;
    *) die "$what: grep for $GUARD in $dir failed (rc=$rc); refusing, since the bundle can't be checked" ;;
  esac
}

state="${SQLLB_STATE_DIR:-$DEFAULT_STATE}"
while [ $# -gt 0 ]; do
  case "$1" in
    --state) state="${2:?--state DIR}"; shift 2 ;;
    *) sed -n '2,22p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2; exit 2 ;;
  esac
done
[ -d "$state" ] || die "state dir $state not found"
state="$(cd "$state" && pwd)"
case "$state" in *"$GUARD"*) die "state dir $state is under $GUARD" ;; esac

# Never swap control scripts under a harness run or another build's window.
busy() {
  local f
  for f in "$state/RUN_IN_PROGRESS" "$state"/*_WINDOW; do
    [ ! -e "$f" ] || { echo "${f##*/}"; return 0; }
  done
  return 1
}
if b="$(busy)"; then die "$state/$b exists: wait until no run or build window is open, then install"; fi

dest="$state/archs/D3"
mkdir -p "$dest"
lock="$dest/.install.lock"
(set -C && : >"$lock") 2>/dev/null || die "$lock exists: another install is running (remove it if stale)"
root="" tmpf=""
cleanup() {
  if [ -n "$tmpf" ]; then rm -f "$tmpf"; fi
  if [ -n "$root" ]; then rm -rf "$root"; fi
  rm -f "$lock"
}
trap cleanup EXIT
root="$(mktemp -d "${TMPDIR:-/tmp}/d3-install.XXXXXX")"
root="$(cd "$root" && pwd)"
stage="$root/bundle"

SOURCES=(control.sh harness.yaml runbook.md)
FILES=(harness.yaml runbook.md MANIFEST control.sh) # swap order: control.sh last
mode_of() { case "$1" in control.sh) echo 755 ;; *) echo 644 ;; esac; }

mkdir -p "$stage"
for f in "${SOURCES[@]}"; do cp "$HERE/$f" "$stage/$f"; done
bash -n "$stage/control.sh" || die "bash -n failed: control.sh"

validator="$state/tools/validate-harness-config.sh"
if [ -f "$validator" ]; then
  set +e
  vout="$(bash "$validator" "$stage/harness.yaml" 2>&1)"
  vrc=$?
  set -e
  case "$vrc" in
    0) log "harness.yaml: ${vout%%$'\n'*}" ;;
    2) log "WARNING: harness validator unavailable (rc 2): $vout" ;;
    *) die "harness.yaml is not valid for the harness: $vout" ;;
  esac
else
  log "WARNING: $validator not found; harness.yaml not validated"
fi

src_git=false
top="$(git -C "$REPO" rev-parse --show-toplevel 2>/dev/null || true)"
if [ -n "$top" ] && [ "$(cd "$top" 2>/dev/null && pwd -P)" = "$(cd "$REPO" && pwd -P)" ]; then src_git=true; fi
commit=unknown ref=unknown dirty=unknown dirty_files=""
if [ "$src_git" = true ]; then
  commit="$(git -C "$REPO" rev-parse --verify -q HEAD || echo unknown)"
  ref="$(git -C "$REPO" rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
fi
if [ "$commit" != unknown ]; then
  dirty_files="$(git -C "$REPO" status --porcelain -- "${SOURCES[@]/#/archs/d3/}" | awk '{print $NF}' | paste -sd' ' -)"
  if [ -n "$dirty_files" ]; then dirty=true; else dirty=false; fi
else
  log "WARNING: $REPO is not a git checkout; MANIFEST records source_ref/source_commit/source_dirty unknown"
fi
{
  echo "arch: D3"
  echo "installed_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "installer: archs/d3/install.sh"
  echo "source_ref: $ref"
  echo "source_commit: $commit"
  echo "source_dirty: $dirty${dirty_files:+ ($dirty_files)}"
  (cd "$stage" && shasum -a 256 "${SOURCES[@]}")
} >"$stage/MANIFEST"
for f in "${FILES[@]}"; do chmod "$(mode_of "$f")" "$stage/$f"; done
[ "$dirty" != true ] || log "WARNING: installing uncommitted changes: $dirty_files"

check_guard "bundle" "$stage" .

# run_status DIR: control.sh status from /tmp with the harness's environment (SQLLB_STATE_DIR set, no
# ENV_FILE). Prints the JSON line; fails unless exit 0 (running) or 3 (stopped or paused).
run_status() {
  local out rc=0
  out="$(cd /tmp && env -u ENV_FILE SQLLB_STATE_DIR="$state" "$1/control.sh" status)" || rc=$?
  case "$rc" in 0 | 3) printf '%s\n' "$out" ;; *) die "$1/control.sh status failed (rc=$rc): $out" ;; esac
}
run_status "$stage" >/dev/null

# Swap: a temp copy next to each target, renamed over it (rename(2) is atomic).
for f in "${FILES[@]}"; do
  tmpf="$(mktemp "$dest/.$f.install.XXXXXX")"
  cp "$stage/$f" "$tmpf"
  chmod "$(mode_of "$f")" "$tmpf"
  mv -f "$tmpf" "$dest/$f"
  tmpf=""
done

(cd "$dest" && grep -E '^[0-9a-f]{64}  ' MANIFEST | shasum -a 256 -c --status) || die "installed files don't match $dest/MANIFEST"
check_guard "installed bundle" "$dest" "${FILES[@]}"
log "installed $dest from $ref $commit (dirty: $dirty)"
log "status of the installed bundle, run from /tmp:"
run_status "$dest"
sed 's/^/  /' "$dest/MANIFEST"
