#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
T="$(mktemp -d "${TMPDIR:-/tmp}/d4-install-test.XXXXXX")"
OLD_TMP_CREATED=false
OLD_GREP_OUT="${TMPDIR:-/tmp}/d4-install-grep.out"
OLD_GREP_ERR="${TMPDIR:-/tmp}/d4-install-grep.err"
cleanup() {
  rm -rf "$T"
  if [ "$OLD_TMP_CREATED" = true ]; then
    rm -rf "$OLD_GREP_OUT" "$OLD_GREP_ERR"
  fi
}
trap cleanup EXIT

STATE="$T/state"
MAIN="$T/main"
BIN="$T/bin"
mkdir -p "$STATE/archs" "$MAIN" "$BIN"
: >"$MAIN/.env"

cat >"$BIN/databricks" <<'SH'
#!/usr/bin/env sh
if [ "$1" = "fs" ] && [ "$2" = "cat" ]; then
  exit 1
fi
if [ "$1" = "postgres" ]; then
  printf '{}\n'
  exit 0
fi
printf '{}\n'
SH
cat >"$BIN/aws" <<'SH'
#!/usr/bin/env sh
printf '{}\n'
SH
chmod 755 "$BIN/databricks" "$BIN/aws"

PATH="$BIN:$PATH" "$ROOT/archs/d4/install.sh" --state "$STATE" --main-checkout "$MAIN" >"$T/install.out"

DEST="$STATE/archs/D4"
for f in control.sh d4_logic.py pg_connection.py streaming_job.py harness.yaml harness-trigger-sweep.yaml runbook.md MANIFEST; do
  [ -f "$DEST/$f" ] || { echo "missing installed $f" >&2; exit 1; }
done
for f in install.sh lakebase.sh smoke.sh smoke.py __init__.py; do
  [ ! -e "$DEST/$f" ] || { echo "unexpected bundled $f" >&2; exit 1; }
done
[ ! -d "$DEST/tests" ] || { echo "unexpected bundled tests/" >&2; exit 1; }
[ ! -d "$DEST/__pycache__" ] || { echo "unexpected bundled __pycache__/" >&2; exit 1; }

touch "$STATE/RUN_IN_PROGRESS"
if PATH="$BIN:$PATH" "$ROOT/archs/d4/install.sh" --state "$STATE" --main-checkout "$MAIN" >"$T/install.busy.out" 2>&1; then
  echo "install unexpectedly succeeded while RUN_IN_PROGRESS exists" >&2
  exit 1
fi
rm -f "$STATE/RUN_IN_PROGRESS"

if [ ! -e "$OLD_GREP_OUT" ] && [ ! -e "$OLD_GREP_ERR" ]; then
  mkdir "$OLD_GREP_OUT" "$OLD_GREP_ERR"
  OLD_TMP_CREATED=true
  PATH="$BIN:$PATH" "$ROOT/archs/d4/install.sh" --state "$STATE" --main-checkout "$MAIN" >"$T/install.fixed-tmp-dir.out"
fi

mkdir -p "$T/badbin"
cat >"$T/badbin/grep" <<'SH'
#!/usr/bin/env sh
exit 2
SH
chmod 755 "$T/badbin/grep"
if PATH="$T/badbin:$BIN:$PATH" "$ROOT/archs/d4/install.sh" --state "$STATE" --main-checkout "$MAIN" >"$T/install.grep.out" 2>&1; then
  echo "install unexpectedly succeeded when grep failed" >&2
  exit 1
fi
grep -q "grep failed while checking staged bundle" "$T/install.grep.out"

EXPORT_PARENT="$T/export-parent"
EXPORT_REPO="$EXPORT_PARENT/exported"
mkdir -p "$EXPORT_REPO/archs"
git -C "$EXPORT_PARENT" init -q
git -C "$EXPORT_PARENT" config user.email test@example.com
git -C "$EXPORT_PARENT" config user.name test
echo parent >"$EXPORT_PARENT/README"
git -C "$EXPORT_PARENT" add README
git -C "$EXPORT_PARENT" commit -q -m parent
cp -R "$ROOT/archs/d4" "$EXPORT_REPO/archs/d4"
if PATH="$BIN:$PATH" "$EXPORT_REPO/archs/d4/install.sh" --state "$STATE" >"$T/install.export-missing-main.out" 2>&1; then
  echo "exported install unexpectedly succeeded without --main-checkout" >&2
  exit 1
fi
PATH="$BIN:$PATH" "$EXPORT_REPO/archs/d4/install.sh" --state "$STATE" --main-checkout "$MAIN" >"$T/install.export.out"
grep -q "source_commit: unknown" "$STATE/archs/D4/MANIFEST"
