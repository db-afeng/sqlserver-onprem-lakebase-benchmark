#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
T="$(mktemp -d "${TMPDIR:-/tmp}/d4-install-test.XXXXXX")"
cleanup() { rm -rf "$T"; }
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

PATH="$BIN:$PATH" "$ROOT/archs/d4/install.sh" --state "$STATE" --main-checkout "$MAIN" >/tmp/d4-install-test.out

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
if PATH="$BIN:$PATH" "$ROOT/archs/d4/install.sh" --state "$STATE" --main-checkout "$MAIN" >/tmp/d4-install-test.busy.out 2>&1; then
  echo "install unexpectedly succeeded while RUN_IN_PROGRESS exists" >&2
  exit 1
fi
rm -f "$STATE/RUN_IN_PROGRESS"

mkdir -p "$T/badbin"
cat >"$T/badbin/grep" <<'SH'
#!/usr/bin/env sh
exit 2
SH
chmod 755 "$T/badbin/grep"
if PATH="$T/badbin:$BIN:$PATH" "$ROOT/archs/d4/install.sh" --state "$STATE" --main-checkout "$MAIN" >/tmp/d4-install-test.grep.out 2>&1; then
  echo "install unexpectedly succeeded when grep failed" >&2
  exit 1
fi
grep -q "grep failed while checking staged bundle" /tmp/d4-install-test.grep.out
