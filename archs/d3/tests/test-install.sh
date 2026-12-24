#!/usr/bin/env bash
# shellcheck disable=SC2016  # check() evals single-quoted conditions on purpose (late expansion)
# Offline test of archs/d3/install.sh: no network, no Databricks, Lakebase or AWS calls, nothing written
# outside a temp dir (fake state dir, fake `databricks` CLI that answers only what `control.sh status` asks).
#
#   archs/d3/tests/test-install.sh
#
# 1. Install from this checkout over an older plain-copy install plus a runtime file: exit 0, byte-identical
#    copies, control.sh executable, MANIFEST (source ref/commit/dirty flag from git when this tree is a git
#    checkout's top level, `unknown` otherwise; sha256s that check), no file mentions the worktrees dir, the
#    runtime file untouched, no staging dir, temp copy or lock left, status run on the staged and the
#    installed bundle, only get-endpoint for Lakebase.
# 2. Install from a non-git copy, delete the copy, then run the installed status from /tmp with a `git`
#    that fails: exit 3 (stopped), no git call, MANIFEST `unknown`.
# 3. Refusals leave the installed bundle unchanged: a staged file mentioning the worktrees dir, a failing
#    harness validator, <state>/RUN_IN_PROGRESS, another build's *_WINDOW.
# 4. The worktrees guard fails closed: with a `grep` shim that exits 2 on the guard search, the install
#    refuses at the staged check (installed files unchanged) and, when only the post-swap check fails, still
#    exits non-zero; no lock or temp files are left either way.
set -euo pipefail
d3="$(cd "$(dirname "$0")/.." && pwd)"
repo="$(cd "$d3/../.." && pwd)"
guard="sqllb-bench-""worktrees"
work="$(mktemp -d "${TMPDIR:-/tmp}/d3-install-test.XXXXXX")"
work="$(cd "$work" && pwd)" # TMPDIR may end in /
trap 'rm -rf "$work"' EXIT
state="$work/state"
dest="$state/archs/D3"
mkdir -p "$dest" "$state/outputs" "$work/bin" "$work/nogit" "$work/tmp"
calls="$work/calls.log"
: >"$calls"
cat >"$state/outputs/arch-d3.json" <<'JSON'
{"job_id": {"value": 4242}, "control_dir": {"value": "/Volumes/c/s/ops/control"},
 "lakebase": {"value": {"endpoint_name": "projects/sqllb-d3/branches/production/endpoints/primary"}}}
JSON

cat >"$work/bin/databricks" <<'SHIM'
#!/usr/bin/env bash
# Fake Databricks CLI: logs every call; answers only the reads `control.sh status` makes (no active run).
printf '%s\n' "$*" >>"$CALLS"
case "$1 $2" in
  "jobs list-runs") echo '{"runs": []}' ;;
  "postgres get-endpoint") echo '{"name": "x", "status": {"current_state": "IDLE"}}' ;;
  *) echo "UNHANDLED $*" >>"$CALLS"; exit 1 ;;
esac
SHIM
printf '#!/bin/sh\necho "git $*" >>"%s/git.log"\nexit 97\n' "$work/nogit" >"$work/nogit/git"
# grep shim: the N+1-th and later guard searches (an argument equal to the worktrees dir name) exit 2, as
# for an I/O error; everything else goes to the real grep. GREP_FAIL_AFTER=N, count in GREP_COUNT.
real_grep="$(command -v grep)"
mkdir -p "$work/badgrep"
cat >"$work/badgrep/grep" <<SHIM
#!/bin/sh
for a in "\$@"; do
  if [ "\$a" = "$guard" ]; then
    n=\$(( \$(cat "\$GREP_COUNT" 2>/dev/null || echo 0) + 1 )); echo "\$n" >"\$GREP_COUNT"
    if [ "\$n" -gt "\$GREP_FAIL_AFTER" ]; then echo "grep: simulated read error" >&2; exit 2; fi
  fi
done
exec "$real_grep" "\$@"
SHIM
chmod +x "$work/bin/databricks" "$work/nogit/git" "$work/badgrep/grep"

fail=0
check() { if eval "$2"; then echo "PASS  $1"; else echo "FAIL  $1"; fail=1; fi; }
install() { # install <install.sh> [STATE]: run the installer with the fake CLI; sets rc
  set +e
  env -u SQLLB_STATE_DIR PATH="$work/bin:$PATH" CALLS="$calls" GIT_CEILING_DIRECTORIES="$work" TMPDIR="$work/tmp" \
    bash "$1" --state "${2:-$state}" >"$work/install.out" 2>"$work/install.err"
  rc=$?
  set -e
}
install_badgrep() { # install_badgrep N: the installer with the grep shim failing after N guard searches; sets rc
  rm -f "$work/grep.count"
  set +e
  env -u SQLLB_STATE_DIR PATH="$work/badgrep:$work/bin:$PATH" CALLS="$calls" GREP_FAIL_AFTER="$1" \
    GREP_COUNT="$work/grep.count" GIT_CEILING_DIRECTORIES="$work" TMPDIR="$work/tmp" \
    bash "$d3/install.sh" --state "$state" >"$work/install.out" 2>"$work/install.err"
  rc=$?
  set -e
}
copy_sources() { mkdir -p "$1/archs/d3" && cp "$d3"/{install.sh,control.sh,harness.yaml,runbook.md} "$1/archs/d3/"; }
same_as_sources() { local f; for f in control.sh harness.yaml runbook.md; do cmp -s "$1/$f" "$d3/$f" || return 1; done; }
manifest_ok() { # 3 sha256 lines, all matching
  [ "$(grep -c -E '^[0-9a-f]{64}  ' "$1/MANIFEST")" = 3 ] &&
    (cd "$1" && grep -E '^[0-9a-f]{64}  ' MANIFEST | shasum -a 256 -c --status)
}
leftovers() { { find "$1" -maxdepth 1 \( -name '.*.install.*' -o -name '.install.lock' \); find "$work/tmp" -mindepth 1 -maxdepth 1; } | head -3; }
fingerprint() { (cd "$dest" && shasum -a 256 control.sh harness.yaml runbook.md MANIFEST 2>&1) || true; }

# --- 1. install from this checkout over an older plain-copy install --------------------------------
src_top="$(git -C "$repo" rev-parse --show-toplevel 2>/dev/null || true)"
if [ -n "$src_top" ] && [ "$(cd "$src_top" && pwd -P)" = "$(cd "$repo" && pwd -P)" ]; then
  want_commit="$(git -C "$repo" rev-parse HEAD)" want_ref="$(git -C "$repo" rev-parse --abbrev-ref HEAD)" want_dirty=false
  [ -z "$(git -C "$repo" status --porcelain -- archs/d3/{control.sh,harness.yaml,runbook.md})" ] || want_dirty=true
  src_kind="git checkout"
else
  want_commit=unknown want_ref=unknown want_dirty=unknown src_kind="not a git checkout"
fi
printf 'old\n' >"$dest/control.sh"
printf 'old\n' >"$dest/runbook.md"
echo '{"kind": "proof"}' >"$dest/proof.json"
# shellcheck disable=SC2034  # read by the check() evals below
proof_sum="$(shasum -a 256 <"$dest/proof.json")"
install "$d3/install.sh"
check "install: exit 0 (rc=$rc)" '[ "$rc" = 0 ]'
check "copies are byte-identical to the sources; control.sh executable, others not" \
  'same_as_sources "$dest" && [ -x "$dest/control.sh" ] && [ ! -x "$dest/harness.yaml" ] && [ -f "$dest/MANIFEST" ]'
check "MANIFEST ($src_kind): source_commit $want_commit, source_ref $want_ref, source_dirty $want_dirty; sha256s check" \
  'grep -qx "source_commit: $want_commit" "$dest/MANIFEST" && grep -qx "source_ref: $want_ref" "$dest/MANIFEST" &&
   grep -q "^source_dirty: $want_dirty" "$dest/MANIFEST" && manifest_ok "$dest"'
check "no bundle file (MANIFEST included) mentions the worktrees dir" \
  '! (cd "$dest" && grep -qF "$guard" control.sh harness.yaml runbook.md MANIFEST)'
check "runtime file untouched; no staging dir, temp copy or lock left" \
  '[ "$(shasum -a 256 <"$dest/proof.json")" = "$proof_sum" ] && [ -z "$(leftovers "$dest")" ]'
check "status ran on the staged and the installed bundle (2 get-endpoint) and was printed" \
  '[ "$(grep -c "^postgres get-endpoint" "$calls")" = 2 ] && grep -q "\"arch\":\"D3\"" "$work/install.out"'
check "no get-synced-table, no unhandled CLI call" '! grep -q -E "get-synced-table|^UNHANDLED" "$calls"'

# --- 2. the bundle outlives its source and runs no git ---------------------------------------------
state2="$work/state2"
mkdir -p "$state2/outputs" && cp "$state/outputs/arch-d3.json" "$state2/outputs/"
copy_sources "$work/src"
install "$work/src/archs/d3/install.sh" "$state2"
check "install from a non-git copy: exit 0 (rc=$rc), source_ref/commit/dirty unknown, sha256s check" \
  '[ "$rc" = 0 ] && grep -qx "source_commit: unknown" "$state2/archs/D3/MANIFEST" &&
   grep -qx "source_ref: unknown" "$state2/archs/D3/MANIFEST" && grep -qx "source_dirty: unknown" "$state2/archs/D3/MANIFEST" &&
   manifest_ok "$state2/archs/D3"'
rm -rf "$work/src"
set +e
(cd /tmp && env -u ENV_FILE SQLLB_STATE_DIR="$state2" PATH="$work/nogit:$work/bin:$PATH" CALLS="$calls" \
  "$state2/archs/D3/control.sh" status >"$work/status2.json" 2>"$work/status2.err")
rc=$?
set -e
check "source deleted: installed status from /tmp exits 3 (stopped), Lakebase IDLE via get-endpoint" \
  '[ "$rc" = 3 ] && jq -e ".arch == \"D3\" and .state == \"stopped\" and .lakebase_state == \"IDLE\"" "$work/status2.json" >/dev/null'
check "the installed bundle runs no git" '[ ! -e "$work/nogit/git.log" ]'

# --- 3. refusals leave the installed bundle alone --------------------------------------------------
# shellcheck disable=SC2034  # read by the check() evals below
before="$(fingerprint)"
copy_sources "$work/src3"
echo "see $guard/d3-driver-jvm" >>"$work/src3/archs/d3/runbook.md"
install "$work/src3/archs/d3/install.sh"
check "refuses a bundle mentioning the worktrees dir (rc=$rc); installed files unchanged, no leftovers" \
  '[ "$rc" != 0 ] && grep -q "mention $guard" "$work/install.err" && [ "$(fingerprint)" = "$before" ] && [ -z "$(leftovers "$dest")" ]'
mkdir -p "$state/tools"
printf '#!/usr/bin/env bash\necho "FAIL bad config"\nexit 1\n' >"$state/tools/validate-harness-config.sh"
install "$d3/install.sh"
check "refuses when the harness validator rejects harness.yaml (rc=$rc); installed files unchanged" \
  '[ "$rc" != 0 ] && grep -q "not valid for the harness" "$work/install.err" && [ "$(fingerprint)" = "$before" ] && [ -z "$(leftovers "$dest")" ]'
rm -f "$state/tools/validate-harness-config.sh"
: >"$state/RUN_IN_PROGRESS"
install "$d3/install.sh"
check "refuses while RUN_IN_PROGRESS exists (rc=$rc); installed files unchanged" \
  '[ "$rc" != 0 ] && grep -q RUN_IN_PROGRESS "$work/install.err" && [ "$(fingerprint)" = "$before" ]'
rm -f "$state/RUN_IN_PROGRESS"
: >"$state/D4_SMOKE_WINDOW"
install "$d3/install.sh"
check "refuses while another build's *_WINDOW exists (rc=$rc); installed files unchanged" \
  '[ "$rc" != 0 ] && grep -q D4_SMOKE_WINDOW "$work/install.err" && [ "$(fingerprint)" = "$before" ] && [ -z "$(leftovers "$dest")" ]'
rm -f "$state/D4_SMOKE_WINDOW"

# --- 4. the worktrees guard fails closed ----------------------------------------------------------
install_badgrep 0
check "grep rc 2 on the staged guard check: refused (rc=$rc); installed files unchanged, no leftovers" \
  '[ "$rc" != 0 ] && grep -q "^\[d3-install\] ERROR: bundle: grep for $guard .* failed (rc=2)" "$work/install.err" &&
   [ "$(cat "$work/grep.count")" = 1 ] && [ "$(fingerprint)" = "$before" ] && [ -z "$(leftovers "$dest")" ]'
install_badgrep 1
check "grep rc 2 on the installed guard check (after the swap): exit non-zero (rc=$rc), no leftovers" \
  '[ "$rc" != 0 ] && grep -q "^\[d3-install\] ERROR: installed bundle: grep for $guard .* failed (rc=2)" "$work/install.err" &&
   [ "$(cat "$work/grep.count")" = 2 ] && [ -z "$(leftovers "$dest")" ]'
install "$d3/install.sh"
check "with the real grep again: exit 0 (rc=$rc), MANIFEST checks" '[ "$rc" = 0 ] && manifest_ok "$dest"'

if [ "$fail" = 0 ]; then echo "ALL PASS"; else
  echo "FAILED"
  for f in install.err status2.err; do [ ! -s "$work/$f" ] || sed "s|^|  $f: |" "$work/$f" | tail -20; done
  exit 1
fi
