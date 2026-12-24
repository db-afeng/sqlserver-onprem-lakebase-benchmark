#!/usr/bin/env bash
# shellcheck disable=SC2016  # check() evals single-quoted conditions on purpose (late expansion)
# Offline test of archs/d2/install.sh: no network, no Databricks, Lakebase or AWS
# calls, nothing written outside a temp dir (fake main checkout with an empty
# .env, fake `databricks` CLI that answers only what `status` asks).
#
#   archs/d2/tests/test-install.sh
#
# 1. Install from this checkout into a temp state dir holding an older install's
#    `repo` pointer (naming a worktree) and an ids.json: exit 0, the bundle
#    layout, byte-identical copies, MANIFEST (source ref/commit/dirty flag from
#    git when this tree is a git checkout, `unknown` when it is an export such
#    as `git archive`; sha256s that check), no file mentions
#    sqllb-bench-worktrees, `repo` deleted, ids.json untouched, no staging dir,
#    temp copy or lock left, status run before and after the swap, no
#    get-synced-table.
# 2. Install from a copy of the sources, delete the copy, then run the installed
#    status from /tmp with a `git` that fails and no SQLLB_STATE_DIR / ENV_FILE:
#    it works, its only git calls are `git -C <main checkout>` (bundled env.sh),
#    and it reads <main>/../sqllb-bench-state.
# 2b. A copy inside another git repo records `unknown`, never that repo's
#    commit, and without --main-checkout / --state the installer refuses
#    instead of deriving them from that repo.
# 3. Refusals leave the installed bundle unchanged: a staged file mentioning
#    sqllb-bench-worktrees, <state>/RUN_IN_PROGRESS, another build's *_WINDOW.
# 4. tests/test-control-no-wake.sh against the installed bundle.
set -euo pipefail
d2="$(cd "$(dirname "$0")/.." && pwd)"
repo="$(cd "$d2/../.." && pwd)"
work="$(mktemp -d "${TMPDIR:-/tmp}/d2-install-test.XXXXXX")"
work="$(cd "$work" && pwd)" # TMPDIR may end in /; the installer normalizes paths
trap 'rm -rf "$work"' EXIT
main="$work/main" state="$work/state"
dest="$state/archs/D2"
mkdir -p "$main/.git" "$dest" "$work/bin" "$work/nogit" "$work/tmp"
: >"$main/.env"
calls="$work/calls.log"
: >"$calls"

cat >"$work/bin/databricks" <<'SHIM'
#!/usr/bin/env bash
# Fake Databricks CLI: logs every call; answers only the reads `control.sh status` makes.
printf '%s\n' "$*" >>"$CALLS"
args=()
while [ $# -gt 0 ]; do
  case "$1" in --profile | -p | -o | --output) shift 2 ;; *) args+=("$1"); shift ;; esac
done
set -- "${args[@]}"
ep=projects/sqllb-d2/branches/production/endpoints/ep-fake
case "$1 $2" in
  "pipelines get") printf '{"pipeline_id": "%s", "state": "IDLE", "latest_updates": []}\n' "$3" ;;
  "postgres list-endpoints") echo "[{\"name\": \"$ep\", \"status\": {\"endpoint_type\": \"ENDPOINT_TYPE_READ_WRITE\"}}]" ;;
  "postgres get-endpoint") echo "{\"name\": \"$ep\", \"status\": {\"current_state\": \"IDLE\"}}" ;;
  *) echo "UNHANDLED $*" >>"$CALLS"; exit 1 ;;
esac
SHIM
printf '#!/bin/sh\necho "git $*" >>"%s/git.log"\nexit 97\n' "$work/nogit" >"$work/nogit/git"
chmod +x "$work/bin/databricks" "$work/nogit/git"

fail=0
check() { if eval "$2"; then echo "PASS  $1"; else echo "FAIL  $1"; fail=1; fi; }
install() { # install <install.sh> [STATE]: run the installer with the fake CLI; sets rc
  install_args "$1" --state "${2:-$state}" --main-checkout "$main"
}
install_args() { # install_args <install.sh> ARGS...: same, with exactly ARGS (no SQLLB_STATE_DIR); sets rc
  local sh="$1"
  shift
  set +e
  env -u SQLLB_STATE_DIR PATH="$work/bin:$PATH" CALLS="$calls" GIT_CEILING_DIRECTORIES="$work" TMPDIR="$work/tmp" \
    bash "$sh" "$@" >"$work/install.out" 2>"$work/install.err"
  rc=$?
  set -e
}
manifest_field() { sed -n "s/^$2: \([^ ]*\).*/\1/p" "$1/MANIFEST"; } # manifest_field DIR KEY: first word
copy_sources() { # copy_sources DIR: the files install.sh needs, in the repo layout, outside git
  mkdir -p "$1/archs/d2" "$1/scripts/lib"
  cp "$d2"/{install.sh,control.sh,lib.sh,d2ctl.py,harness.yaml,runbook.md} "$1/archs/d2/"
  cp "$repo"/scripts/lib/{env.sh,mssql.sh} "$1/scripts/lib/"
}
bundle_files="control.sh lib.sh d2ctl.py harness.yaml runbook.md scripts/lib/env.sh scripts/lib/mssql.sh scripts/lib/MAIN_CHECKOUT"
has_bundle() { # has_bundle DIR
  local f
  for f in $bundle_files MANIFEST; do [ -f "$1/$f" ] || return 1; done
}
same_as_sources() { # same_as_sources DIR
  local f
  for f in control.sh lib.sh d2ctl.py harness.yaml runbook.md; do cmp -s "$1/$f" "$d2/$f" || return 1; done
  for f in env.sh mssql.sh; do cmp -s "$1/scripts/lib/$f" "$repo/scripts/lib/$f" || return 1; done
}
manifest_ok() { # manifest_ok DIR: 8 sha256 lines, all matching
  [ "$(grep -c -E '^[0-9a-f]{64}  ' "$1/MANIFEST")" = 8 ] &&
    (cd "$1" && grep -E '^[0-9a-f]{64}  ' MANIFEST | shasum -a 256 -c --status)
}
# shellcheck disable=SC2086  # $bundle_files is a word list
worktree_refs() { (cd "$1" && grep -l -F sqllb-bench-worktrees $bundle_files MANIFEST 2>&1 || true); }
leftovers() { # leftovers DIR: temp copies or lock in the bundle, staging dirs in the installer's TMPDIR
  { find "$1" -maxdepth 3 \( -name '.*.install.*' -o -name '.install.lock' \); find "$work/tmp" -mindepth 1 -maxdepth 1; } | head -3
}
fingerprint() { (cd "$dest" && shasum -a 256 control.sh lib.sh MANIFEST scripts/lib/MAIN_CHECKOUT 2>&1) || true; }

# --- 1. install from this checkout over an older install ----------------------
# Expected provenance, decided like install.sh: git only when this tree is a git
# checkout's top level; `unknown` from an export (git archive, a copy).
src_top="$(git -C "$repo" rev-parse --show-toplevel 2>/dev/null || true)"
if [ -n "$src_top" ] && [ "$(cd "$src_top" && pwd -P)" = "$(cd "$repo" && pwd -P)" ]; then
  want_commit="$(git -C "$repo" rev-parse HEAD)" want_ref="$(git -C "$repo" rev-parse --abbrev-ref HEAD)"
  want_dirty=false
  [ -z "$(git -C "$repo" status --porcelain -- archs/d2/{control.sh,lib.sh,d2ctl.py,harness.yaml,runbook.md} \
    scripts/lib/{env.sh,mssql.sh})" ] || want_dirty=true
  src_kind="git checkout"
else
  want_commit=unknown want_ref=unknown want_dirty=unknown src_kind="not a git checkout"
fi
printf '%s\n' /x/sqllb-bench-worktrees/arch-d2-lfc /x/main >"$dest/repo"
echo '{"lfc_pipeline_id": "lfc-1", "sync_pipeline_id": "sync-1"}' >"$dest/ids.json"
# shellcheck disable=SC2034  # read by the check() evals below
ids_sum="$(shasum -a 256 <"$dest/ids.json")"
install "$d2/install.sh"
check "install: exit 0 (rc=$rc)" '[ "$rc" = 0 ]'
check "layout: 8 bundle files + MANIFEST; control.sh, d2ctl.py executable" \
  'has_bundle "$dest" && [ -x "$dest/control.sh" ] && [ -x "$dest/d2ctl.py" ]'
check "copies are byte-identical to the sources; MAIN_CHECKOUT = main checkout" \
  'same_as_sources "$dest" && [ "$(cat "$dest/scripts/lib/MAIN_CHECKOUT")" = "$main" ]'
check "MANIFEST ($src_kind): source_commit $want_commit, source_ref $want_ref, source_dirty $want_dirty; sha256s check" \
  'grep -qx "source_commit: $want_commit" "$dest/MANIFEST" && grep -qx "source_ref: $want_ref" "$dest/MANIFEST" &&
   [ "$(manifest_field "$dest" source_dirty)" = "$want_dirty" ] && manifest_ok "$dest"'
check "no bundle file (MANIFEST included) mentions sqllb-bench-worktrees" '[ -z "$(worktree_refs "$dest")" ]'
check "old repo pointer deleted, ids.json untouched, no staging dir, temp copy or lock left" \
  '[ ! -e "$dest/repo" ] && [ "$(shasum -a 256 <"$dest/ids.json")" = "$ids_sum" ] && [ -z "$(leftovers "$dest")" ]'
check "status ran on the staged and the installed bundle and was printed" \
  '[ "$(grep -c "postgres get-endpoint" "$calls")" = 2 ] && grep -q "\"arch\":\"D2\"" "$work/install.out"'
check "install: no get-synced-table, no unhandled CLI call" '! grep -q -E "get-synced-table|^UNHANDLED" "$calls"'

# --- 2. the bundle outlives its source and runs no git -------------------------
state2="$work/sqllb-bench-state" # = dirname(main)/sqllb-bench-state, the bundle's default
mkdir -p "$state2/archs/D2"
echo '{"lfc_pipeline_id": "lfc-2", "sync_pipeline_id": "sync-2"}' >"$state2/archs/D2/ids.json"
copy_sources "$work/src"
install "$work/src/archs/d2/install.sh" "$state2"
check "install from a non-git copy: exit 0 (rc=$rc), source_ref/commit/dirty unknown" \
  '[ "$rc" = 0 ] && grep -qx "source_commit: unknown" "$state2/archs/D2/MANIFEST" &&
   grep -qx "source_ref: unknown" "$state2/archs/D2/MANIFEST" && [ "$(manifest_field "$state2/archs/D2" source_dirty)" = unknown ] &&
   manifest_ok "$state2/archs/D2"'
rm -rf "$work/src"
set +e
(cd /tmp && env -u ENV_FILE -u SQLLB_STATE_DIR -u SQLLB_REPO_ROOT PATH="$work/nogit:$work/bin:$PATH" CALLS="$calls" \
  "$state2/archs/D2/control.sh" status >"$work/status2.json" 2>"$work/status2.err")
rc=$?
set -e
check "source deleted: installed status from /tmp exits 3 (stopped), Lakebase IDLE via get-endpoint" \
  '[ "$rc" = 3 ] && jq -e ".arch == \"D2\" and .lakebase.state == \"IDLE\"" "$work/status2.json" >/dev/null'
check "no SQLLB_STATE_DIR: the bundle reads <main>/../sqllb-bench-state (its ids.json)" \
  'jq -e ".lfc.pipeline_id == \"lfc-2\" and .sync.pipeline_id == \"sync-2\"" "$work/status2.json" >/dev/null'
check "the installed bundle's only git calls are git -C <main checkout> (bundled env.sh)" \
  '[ -s "$work/nogit/git.log" ] && [ -z "$(awk -v p="git -C $main " "index(\$0, p) != 1" "$work/nogit/git.log")" ]'

# --- 2b. a copy inside another git repo: unknown, and no defaults from that repo -
outer="$work/outer" state3="$work/state3"
mkdir -p "$outer" "$state3/archs/D2"
git -C "$outer" init -q
git -C "$outer" -c user.name=fixture -c user.email=fixture@example.invalid commit -q --allow-empty -m outer >/dev/null 2>&1 || true
outer_sha="$(git -C "$outer" rev-parse --verify -q HEAD || true)"
echo '{"lfc_pipeline_id": "lfc-3", "sync_pipeline_id": "sync-3"}' >"$state3/archs/D2/ids.json"
copy_sources "$outer/src"
install "$outer/src/archs/d2/install.sh" "$state3"
check "copy inside another git repo (HEAD ${outer_sha:0:8}): exit 0 (rc=$rc), MANIFEST unknown, not that repo's commit" \
  '[ "$rc" = 0 ] && [ -n "$outer_sha" ] && ! grep -q "$outer_sha" "$state3/archs/D2/MANIFEST" &&
   grep -qx "source_commit: unknown" "$state3/archs/D2/MANIFEST" && grep -qx "source_ref: unknown" "$state3/archs/D2/MANIFEST" &&
   [ "$(manifest_field "$state3/archs/D2" source_dirty)" = unknown ] && manifest_ok "$state3/archs/D2"'
# shellcheck disable=SC2034  # read by the check() evals below
m3="$(shasum -a 256 <"$state3/archs/D2/MANIFEST")"
install_args "$outer/src/archs/d2/install.sh" --state "$state3"
check "copy without --main-checkout: refused (rc=$rc), not taken from the enclosing repo" \
  '[ "$rc" != 0 ] && grep -q "not a git checkout.*--main-checkout" "$work/install.err" &&
   [ "$(shasum -a 256 <"$state3/archs/D2/MANIFEST")" = "$m3" ]'
install_args "$outer/src/archs/d2/install.sh" --main-checkout "$main"
check "copy without --state or SQLLB_STATE_DIR: refused (rc=$rc), not derived from the enclosing repo" \
  '[ "$rc" != 0 ] && grep -q "not a git checkout.*--state" "$work/install.err" &&
   [ "$(shasum -a 256 <"$state3/archs/D2/MANIFEST")" = "$m3" ]'

# --- 3. refusals leave the installed bundle alone ------------------------------
# shellcheck disable=SC2034  # read by the check() evals below
before="$(fingerprint)"
copy_sources "$work/src3"
echo "see sqllb-bench-worktrees/arch-d2-lfc" >>"$work/src3/archs/d2/runbook.md"
install "$work/src3/archs/d2/install.sh"
check "refuses a bundle mentioning sqllb-bench-worktrees (rc=$rc); installed files unchanged, no leftovers" \
  '[ "$rc" != 0 ] && grep -q "mention sqllb-bench-worktrees" "$work/install.err" && [ "$(fingerprint)" = "$before" ] &&
   [ -z "$(leftovers "$dest")" ]'
: >"$state/RUN_IN_PROGRESS"
install "$d2/install.sh"
check "refuses while RUN_IN_PROGRESS exists (rc=$rc); installed files unchanged" \
  '[ "$rc" != 0 ] && grep -q RUN_IN_PROGRESS "$work/install.err" && [ "$(fingerprint)" = "$before" ]'
rm -f "$state/RUN_IN_PROGRESS"
: >"$state/X3_PROOF_WINDOW"
install "$d2/install.sh"
check "refuses while another build's *_WINDOW exists (rc=$rc); installed files unchanged" \
  '[ "$rc" != 0 ] && grep -q X3_PROOF_WINDOW "$work/install.err" && [ "$(fingerprint)" = "$before" ] && [ -z "$(leftovers "$dest")" ]'
rm -f "$state/X3_PROOF_WINDOW"

# --- 4. the no-wake checks against the installed bundle ------------------------
set +e
bash "$d2/tests/test-control-no-wake.sh" "$dest" >"$work/no-wake.out" 2>&1
rc=$?
set -e
check "test-control-no-wake.sh on the installed bundle: ALL PASS (rc=$rc)" '[ "$rc" = 0 ] && tail -1 "$work/no-wake.out" | grep -qx "ALL PASS"'

if [ "$fail" = 0 ]; then echo "ALL PASS"; else
  echo "FAILED"
  for f in install.err status2.err no-wake.out; do [ ! -s "$work/$f" ] || sed "s|^|  $f: |" "$work/$f" | tail -20; done
  exit 1
fi
