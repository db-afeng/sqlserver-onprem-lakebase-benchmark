#!/usr/bin/env bash
# Install a self-contained copy of the read-only Cloudflare status tool for the
# harness, so it doesn't depend on any worktree staying around:
#
#   <state>/tools/cloudflare/status.sh      copy of scripts/cloudflare/status.sh
#   <state>/tools/cloudflare/lib.sh         copy of scripts/cloudflare/lib.sh
#   <state>/tools/cloudflare/env.sh         copy of scripts/lib/env.sh (the .env parser)
#   <state>/tools/cloudflare/MAIN_CHECKOUT  path of the main checkout (no secrets)
#   <state>/tools/cloudflare/MANIFEST       source commit, install time, sha256 of each file
#
# Then, from any cwd:  <state>/tools/cloudflare/status.sh plan --json
# env.sh reads MAIN_CHECKOUT and loads <main checkout>/.env with the same parser
# as the repo scripts (ENV_FILE still overrides). Re-run after changing any of
# the three scripts; the copy is replaced file by file.
#
#   scripts/cloudflare/install-tools.sh [--state DIR] [--main-checkout DIR]
# Defaults: --state is SQLLB_STATE_DIR (scripts/lib/env.sh); --main-checkout is
# the parent of this checkout's git common dir.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/env.sh
. "$HERE/../lib/env.sh"

state="$SQLLB_STATE_DIR" main=""
while [ $# -gt 0 ]; do
  case "$1" in
    --state) state="${2:?--state DIR}"; shift 2 ;;
    --main-checkout) main="${2:?--main-checkout DIR}"; shift 2 ;;
    *) sed -n '2,19p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2; exit 1 ;;
  esac
done
if [ -z "$main" ]; then
  main="$(dirname "$(git -C "$SQLLB_REPO_ROOT" rev-parse --path-format=absolute --git-common-dir)")"
fi
main="$(cd "$main" && pwd)"

dest="$state/tools/cloudflare"
mkdir -p "$dest"
stage="$(mktemp -d "$dest/.install.XXXXXX")"
trap 'rm -rf "$stage"' EXIT

cp "$HERE/status.sh" "$HERE/lib.sh" "$stage/"
cp "$SQLLB_REPO_ROOT/scripts/lib/env.sh" "$stage/env.sh"
printf '%s\n' "$main" >"$stage/MAIN_CHECKOUT"
for f in status.sh lib.sh env.sh; do bash -n "$stage/$f"; done
chmod 755 "$stage/status.sh"
chmod 644 "$stage/lib.sh" "$stage/env.sh" "$stage/MAIN_CHECKOUT"

commit="$(git -C "$SQLLB_REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
dirty=""
if [ -n "$(git -C "$SQLLB_REPO_ROOT" status --porcelain -- scripts/cloudflare/status.sh scripts/cloudflare/lib.sh scripts/lib/env.sh 2>/dev/null)" ]; then
  dirty=" (with uncommitted changes)"
fi
{
  echo "installed_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "source: $SQLLB_REPO_ROOT"
  echo "source_commit: $commit$dirty"
  echo "main_checkout: $main"
  (cd "$stage" && shasum -a 256 status.sh lib.sh env.sh MAIN_CHECKOUT)
} >"$stage/MANIFEST"
chmod 644 "$stage/MANIFEST"

for f in status.sh lib.sh env.sh MAIN_CHECKOUT MANIFEST; do
  mv -f "$stage/$f" "$dest/$f"
done
echo "installed $dest (from $commit$dirty; .env: $main/.env)"
sed 's/^/  /' "$dest/MANIFEST"
