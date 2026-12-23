#!/usr/bin/env bash
# Install arch D2's self-contained control bundle (contract §10, "Installed
# control bundles"). The harness runs <state>/archs/D2/control.sh with cwd
# <state>/archs/D2 and calls its `stop` at the start of every other
# architecture's run, so the installed copy must not depend on any checkout
# other than the main checkout's .env:
#
#   <state>/archs/D2/control.sh                 archs/d2/control.sh
#   <state>/archs/D2/lib.sh                     archs/d2/lib.sh (uses ./scripts/lib when present)
#   <state>/archs/D2/d2ctl.py                   archs/d2/d2ctl.py (runmode)
#   <state>/archs/D2/harness.yaml, runbook.md   archs/d2/harness.yaml, archs/d2/runbook.md
#   <state>/archs/D2/scripts/lib/env.sh         scripts/lib/env.sh, unmodified (the .env parser)
#   <state>/archs/D2/scripts/lib/mssql.sh       scripts/lib/mssql.sh (preflight)
#   <state>/archs/D2/scripts/lib/MAIN_CHECKOUT  path of the main checkout, whose .env env.sh reads
#   <state>/archs/D2/MANIFEST                   source commit, dirty flag, sha256 of each file above
#
#   archs/d2/install.sh [--state DIR] [--main-checkout DIR]
#
# Defaults: --state is SQLLB_STATE_DIR (scripts/lib/env.sh); --main-checkout is
# the parent of this checkout's git common dir. Provenance (source ref, commit,
# dirty flag) comes from git only when this tree is itself a git checkout's top
# level; from an export (git archive, a copy), even one unpacked inside another
# repo, MANIFEST records `unknown` and --main-checkout plus --state (or an
# exported SQLLB_STATE_DIR) are required. Refuses while
# <state>/RUN_IN_PROGRESS or any <state>/*_WINDOW exists. Stages the bundle in a
# private temp dir and checks it there: bash -n, a Python syntax check, the
# staged lib.sh must resolve its helpers inside the bundle and .env in the main
# checkout (its only git call is env.sh's `git -C <main checkout>`), the
# harness validator on harness.yaml, MANIFEST, `grep -rF` for
# sqllb-bench-worktrees, and the staged `status` from /tmp. Then replaces each
# file by writing a temp copy in the file's own directory and renaming it into
# place (helpers first, control.sh last; a control.sh that is already running
# keeps reading its old file), deletes the `repo` pointer older installs wrote,
# checks the installed files against MANIFEST and runs the installed `status`
# from /tmp (exit 0 running or 3 stopped; status never wakes Lakebase). Runtime
# files in <state>/archs/D2 (ids.json, smoke and proof outputs) are left alone.
# Never reads .env.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
state_env="${SQLLB_STATE_DIR:-}" # before env.sh derives one from wherever this tree sits
# shellcheck source=../../scripts/lib/env.sh
. "$REPO/scripts/lib/env.sh"

log() { printf '[d2-install] %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

state="" main=""
while [ $# -gt 0 ]; do
  case "$1" in
    --state) state="${2:?--state DIR}"; shift 2 ;;
    --main-checkout) main="${2:?--main-checkout DIR}"; shift 2 ;;
    *) sed -n '2,37p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2; exit 2 ;;
  esac
done
# Is this tree a git checkout (its own top level), not an export, possibly
# unpacked inside some other repo whose HEAD must not be recorded?
src_git=false
top="$(git -C "$REPO" rev-parse --show-toplevel 2>/dev/null || true)"
if [ -n "$top" ] && [ "$(cd "$top" 2>/dev/null && pwd -P)" = "$(cd "$REPO" && pwd -P)" ]; then src_git=true; fi
if [ -z "$main" ]; then
  [ "$src_git" = true ] || die "$REPO is not a git checkout (an export or copy?); pass --main-checkout DIR"
  main="$(dirname "$(git -C "$REPO" rev-parse --path-format=absolute --git-common-dir)")"
fi
if [ -z "$state" ]; then
  [ "$src_git" = true ] || [ -n "$state_env" ] ||
    die "$REPO is not a git checkout (an export or copy?); pass --state DIR or export SQLLB_STATE_DIR"
  state="$SQLLB_STATE_DIR"
fi
[ -d "$main" ] || die "main checkout $main not found"
main="$(cd "$main" && pwd)"
case "$main" in *sqllb-bench-worktrees*) die "main checkout $main is under sqllb-bench-worktrees" ;; esac
[ -d "$main/.git" ] || die "$main is not the main checkout (no .git directory; a linked worktree has a .git file)"
[ -f "$main/.env" ] || die "$main/.env not found"
[ -d "$state" ] || die "state dir $state not found"
state="$(cd "$state" && pwd)"

# Never swap control scripts under a harness run or another build's window.
busy() {
  local f
  for f in "$state/RUN_IN_PROGRESS" "$state"/*_WINDOW; do
    [ ! -e "$f" ] || { echo "${f##*/}"; return 0; }
  done
  return 1
}
if b="$(busy)"; then die "$state/$b exists: wait until no run or build window is open, then install"; fi

dest="$state/archs/D2"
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
root="$(mktemp -d "${TMPDIR:-/tmp}/d2-install.XXXXXX")"
root="$(cd "$root" && pwd)"
stage="$root/bundle"

# Bundle files, in swap order: helpers first, control.sh last.
FILES=(scripts/lib/env.sh scripts/lib/mssql.sh scripts/lib/MAIN_CHECKOUT d2ctl.py lib.sh harness.yaml runbook.md MANIFEST control.sh)
SOURCES=(archs/d2/control.sh archs/d2/lib.sh archs/d2/d2ctl.py archs/d2/harness.yaml archs/d2/runbook.md
  scripts/lib/env.sh scripts/lib/mssql.sh)
mode_of() { case "$1" in control.sh | d2ctl.py) echo 755 ;; *) echo 644 ;; esac; }

mkdir -p "$stage/scripts/lib" "$root/check"
for f in control.sh lib.sh d2ctl.py harness.yaml runbook.md; do cp "$HERE/$f" "$stage/$f"; done
for f in env.sh mssql.sh; do cp "$REPO/scripts/lib/$f" "$stage/scripts/lib/$f"; done
printf '%s\n' "$main" >"$stage/scripts/lib/MAIN_CHECKOUT"

for f in control.sh lib.sh scripts/lib/env.sh scripts/lib/mssql.sh; do
  bash -n "$stage/$f" || die "bash -n failed: $f"
done
python3 -I -c 'import ast, sys; ast.parse(open(sys.argv[1]).read(), sys.argv[1])' "$stage/d2ctl.py" ||
  die "d2ctl.py: Python syntax error"

# Sourced from /tmp with the harness's environment (SQLLB_STATE_DIR set, ENV_FILE
# not) and a git that logs and fails, the staged lib.sh must find its helpers in
# the bundle and .env in the main checkout; git may only be `git -C <main>`.
printf '#!/bin/sh\necho "git $*" >>"%s/git.log"\nexit 97\n' "$root/check" >"$root/check/git"
chmod 755 "$root/check/git"
got="$(cd /tmp && env -u ENV_FILE -u SQLLB_REPO_ROOT SQLLB_STATE_DIR="$state" PATH="$root/check:$PATH" \
  bash -c '. "$1/lib.sh" && printf "%s|%s|%s\n" "$D2_SHLIB" "$SQLLB_REPO_ROOT" "$ENV_FILE"' _ "$stage")" ||
  die "the staged lib.sh failed to load"
[ "$got" = "$stage/scripts/lib|$main|$main/.env" ] ||
  die "the staged lib.sh resolves helpers|main|.env as $got, expected $stage/scripts/lib|$main|$main/.env"
if [ -f "$root/check/git.log" ]; then
  other="$(awk -v p="git -C $main " 'index($0, p) != 1' "$root/check/git.log")"
  [ -z "$other" ] || die "the staged lib.sh runs git outside the main checkout: $other"
fi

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

commit=unknown ref=unknown dirty=unknown dirty_files=""
if [ "$src_git" = true ]; then
  commit="$(git -C "$REPO" rev-parse --verify -q HEAD || echo unknown)"
  ref="$(git -C "$REPO" rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
fi
if [ "$commit" != unknown ]; then
  dirty_files="$(git -C "$REPO" status --porcelain -- "${SOURCES[@]}" | awk '{print $NF}' | paste -sd' ' -)"
  if [ -n "$dirty_files" ]; then dirty=true; else dirty=false; fi
else
  log "WARNING: $REPO is not a git checkout; MANIFEST records source_ref/source_commit/source_dirty unknown"
fi
{
  echo "arch: D2"
  echo "installed_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "installer: archs/d2/install.sh"
  echo "source_ref: $ref"
  echo "source_commit: $commit"
  echo "source_dirty: $dirty${dirty_files:+ ($dirty_files)}"
  echo "main_checkout: $main"
  (cd "$stage" && shasum -a 256 control.sh lib.sh d2ctl.py harness.yaml runbook.md scripts/lib/env.sh scripts/lib/mssql.sh scripts/lib/MAIN_CHECKOUT)
} >"$stage/MANIFEST"
for f in "${FILES[@]}"; do chmod "$(mode_of "$f")" "$stage/$f"; done
[ "$dirty" != true ] || log "WARNING: installing uncommitted changes: $dirty_files"

hits="$(cd "$stage" && grep -rlF sqllb-bench-worktrees . || true)"
[ -z "$hits" ] || die "bundle file(s) mention sqllb-bench-worktrees: $(echo "$hits" | paste -sd' ' -)"

# run_status DIR: control.sh status from /tmp with the harness's environment.
# Prints the JSON line; fails unless exit 0 (running) or 3 (stopped).
run_status() {
  local out rc=0
  out="$(cd /tmp && env -u ENV_FILE -u SQLLB_REPO_ROOT SQLLB_STATE_DIR="$state" "$1/control.sh" status)" || rc=$?
  case "$rc" in 0 | 3) printf '%s\n' "$out" ;; *) die "$1/control.sh status failed (rc=$rc): $out" ;; esac
}
run_status "$stage" >/dev/null

# Swap: a temp copy next to each target, renamed over it (rename(2) is atomic).
mkdir -p "$dest/scripts/lib"
for f in "${FILES[@]}"; do
  tmpf="$(mktemp "$dest/$(dirname "$f")/.$(basename "$f").install.XXXXXX")"
  cp "$stage/$f" "$tmpf"
  chmod "$(mode_of "$f")" "$tmpf"
  mv -f "$tmpf" "$dest/$f"
  tmpf=""
done
rm -f "$dest/repo"

(cd "$dest" && grep -E '^[0-9a-f]{64}  ' MANIFEST | shasum -a 256 -c --status) || die "installed files don't match $dest/MANIFEST"
hits="$(cd "$dest" && grep -rlF sqllb-bench-worktrees "${FILES[@]}" || true)"
[ -z "$hits" ] || die "installed bundle file(s) mention sqllb-bench-worktrees: $(echo "$hits" | paste -sd' ' -)"
log "installed $dest from $ref $commit (dirty: $dirty); .env: $main/.env"
log "status of the installed bundle, run from /tmp:"
run_status "$dest"
sed 's/^/  /' "$dest/MANIFEST"
