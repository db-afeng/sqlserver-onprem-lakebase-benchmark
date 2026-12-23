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

if rg -n --fixed-strings 'sqllb-bench-worktrees' "$stage" >/dev/null; then
  echo "refusing to install: bundled files mention sqllb-bench-worktrees" >&2
  rg -n --fixed-strings 'sqllb-bench-worktrees' "$stage" >&2 || true
  exit 1
fi

rm -rf "$dest/scripts"
rm -f "$dest/MAIN_CHECKOUT"
for f in control.sh harness.yaml runbook.md MANIFEST scripts; do
  mv -f "$stage/$f" "$dest/$f"
done

echo "installed $dest (from $commit; dirty=$dirty; .env: $main/.env)"
sed 's/^/  /' "$dest/MANIFEST"
