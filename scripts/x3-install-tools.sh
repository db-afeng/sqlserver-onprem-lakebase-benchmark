#!/usr/bin/env bash
# Install a self-contained X3 control bundle for the harness:
#
#   <state>/archs/X3/control.sh
#   <state>/archs/X3/harness.yaml
#   <state>/archs/X3/runbook.md
#   <state>/archs/X3/scripts/{x3-source.sh,x3-restore-cdc.sh,x3-setup-distributor.sh,onprem.sh}
#   <state>/archs/X3/scripts/lib/{env.sh,mssql.sh,MAIN_CHECKOUT}
#   <state>/archs/X3/MANIFEST
#
# The installed env.sh is copied unchanged from main. Its adjacent
# scripts/lib/MAIN_CHECKOUT file points at the main checkout's .env and avoids a
# runtime dependency on a git worktree. Re-run after changing any installed file.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/env.sh
. "$HERE/lib/env.sh"

state="$SQLLB_STATE_DIR"
main=""
while [ $# -gt 0 ]; do
  case "$1" in
    --state) state="${2:?--state DIR}"; shift 2 ;;
    --main-checkout) main="${2:?--main-checkout DIR}"; shift 2 ;;
    *) sed -n '2,18p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2; exit 1 ;;
  esac
done

if [ -z "$main" ]; then
  main="$(dirname "$(git -C "$SQLLB_REPO_ROOT" rev-parse --path-format=absolute --git-common-dir)")"
fi
main="$(cd "$main" && pwd)"

dest="$state/archs/X3"
if [ -f "$state/RUN_IN_PROGRESS" ]; then
  echo "refusing to install X3 bundle while $state/RUN_IN_PROGRESS exists" >&2
  exit 1
fi
for window in "$state"/*_WINDOW; do
  [ -e "$window" ] || continue
  echo "refusing to install X3 bundle while shared-source window exists: $window" >&2
  exit 1
done

mkdir -p "$dest"
stage="$(mktemp -d "$dest/.install.XXXXXX")"
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/scripts/lib"

cp "$SQLLB_REPO_ROOT/archs/x3/control.sh" "$stage/control.sh"
cp "$SQLLB_REPO_ROOT/archs/x3/harness.yaml" "$stage/harness.yaml"
cp "$SQLLB_REPO_ROOT/archs/x3/runbook.md" "$stage/runbook.md"
cp "$SQLLB_REPO_ROOT/scripts/x3-source.sh" "$stage/scripts/x3-source.sh"
cp "$SQLLB_REPO_ROOT/scripts/x3-restore-cdc.sh" "$stage/scripts/x3-restore-cdc.sh"
cp "$SQLLB_REPO_ROOT/scripts/x3-setup-distributor.sh" "$stage/scripts/x3-setup-distributor.sh"
cp "$SQLLB_REPO_ROOT/scripts/onprem.sh" "$stage/scripts/onprem.sh"
cp "$SQLLB_REPO_ROOT/scripts/lib/env.sh" "$stage/scripts/lib/env.sh"
cp "$SQLLB_REPO_ROOT/scripts/lib/mssql.sh" "$stage/scripts/lib/mssql.sh"

printf '%s\n' "$main" >"$stage/scripts/lib/MAIN_CHECKOUT"

for f in \
  control.sh \
  scripts/x3-source.sh \
  scripts/x3-restore-cdc.sh \
  scripts/x3-setup-distributor.sh \
  scripts/onprem.sh \
  scripts/lib/env.sh \
  scripts/lib/mssql.sh; do
  bash -n "$stage/$f"
done

chmod 755 "$stage/control.sh" "$stage/scripts/"*.sh
chmod 644 "$stage/harness.yaml" "$stage/runbook.md" "$stage/scripts/lib/"*.sh "$stage/scripts/lib/MAIN_CHECKOUT"

commit="$(git -C "$SQLLB_REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
dirty=false
if [ -n "$(git -C "$SQLLB_REPO_ROOT" status --porcelain -- archs/x3/control.sh archs/x3/harness.yaml archs/x3/runbook.md scripts/x3-source.sh scripts/x3-restore-cdc.sh scripts/x3-setup-distributor.sh scripts/onprem.sh scripts/lib/env.sh scripts/lib/mssql.sh scripts/x3-install-tools.sh 2>/dev/null)" ]; then
  dirty=true
fi
{
  echo "installed_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "source_commit: $commit"
  echo "dirty: $dirty"
  echo "main_checkout: $main"
  (cd "$stage" && shasum -a 256 \
    control.sh \
    harness.yaml \
    runbook.md \
    scripts/x3-source.sh \
    scripts/x3-restore-cdc.sh \
    scripts/x3-setup-distributor.sh \
    scripts/onprem.sh \
    scripts/lib/env.sh \
    scripts/lib/MAIN_CHECKOUT \
    scripts/lib/mssql.sh)
} >"$stage/MANIFEST"
chmod 644 "$stage/MANIFEST"

set +e
grep -rF 'sqllb-bench-worktrees' "$stage" >/dev/null
grep_rc=$?
set -e
case "$grep_rc" in
  0)
    echo "refusing to install: bundled files mention sqllb-bench-worktrees" >&2
    grep -rFn 'sqllb-bench-worktrees' "$stage" >&2 || true
    exit 1
    ;;
  1) ;;
  *)
    echo "refusing to install: grep failed while checking bundled files (rc=$grep_rc)" >&2
    exit 1
    ;;
esac

install_file() {
  local src="$1" rel="$2" target tmp
  target="$dest/$rel"
  mkdir -p "$(dirname "$target")"
  tmp="$(mktemp "$(dirname "$target")/.${rel##*/}.XXXXXX")"
  cp "$src" "$tmp"
  chmod --reference="$src" "$tmp" 2>/dev/null || chmod "$(stat -f %Lp "$src" 2>/dev/null || stat -c %a "$src")" "$tmp"
  mv -f "$tmp" "$target"
}

install_file "$stage/scripts/lib/env.sh" "scripts/lib/env.sh"
install_file "$stage/scripts/lib/MAIN_CHECKOUT" "scripts/lib/MAIN_CHECKOUT"
install_file "$stage/scripts/lib/mssql.sh" "scripts/lib/mssql.sh"
install_file "$stage/scripts/x3-source.sh" "scripts/x3-source.sh"
install_file "$stage/scripts/x3-restore-cdc.sh" "scripts/x3-restore-cdc.sh"
install_file "$stage/scripts/x3-setup-distributor.sh" "scripts/x3-setup-distributor.sh"
install_file "$stage/scripts/onprem.sh" "scripts/onprem.sh"
install_file "$stage/harness.yaml" "harness.yaml"
install_file "$stage/runbook.md" "runbook.md"
install_file "$stage/MANIFEST" "MANIFEST"
rm -f "$dest/MAIN_CHECKOUT"
install_file "$stage/control.sh" "control.sh"

set +e
(cd /tmp && env -u SQLLB_REPO_ROOT SQLLB_STATE_DIR="$state" ENV_FILE="$main/.env" "$dest/control.sh" status >/dev/null)
status_rc=$?
set -e
if [ "$status_rc" -ne 0 ] && [ "$status_rc" -ne 3 ]; then
  echo "installed X3 status check failed with rc=$status_rc" >&2
  exit "$status_rc"
fi

echo "installed $dest (from $commit; dirty=$dirty; .env: $main/.env)"
sed 's/^/  /' "$dest/MANIFEST"
