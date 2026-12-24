#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$ROOT"

eval "$(
  python3 - <<'PY'
from pathlib import Path

text = Path("archs/d4/control.sh").read_text(encoding="utf-8")
start = text.index("driver_extra_java_options()")
brace_depth = 0
started = False
lines = []
for line in text[start:].splitlines():
    lines.append(line)
    brace_depth += line.count("{") - line.count("}")
    if started and brace_depth == 0:
        break
    started = True
print("\n".join(lines))
PY
)"

required="-XX:ReservedCodeCacheSize=512m -XX:+UseCodeCacheFlushing -XX:-UseParallelGC -XX:+UseG1GC -XX:+ExplicitGCInvokesConcurrent"

count_token() {
  local token="$1" value="$2" count=0 part
  for part in $value; do
    [ "$part" = "$token" ] && count=$((count + 1))
  done
  printf '%s' "$count"
}

assert_driver_opts() {
  local value="$1" token
  case " $value " in
    *" $required "*) ;;
    *) echo "missing required ordered JVM flags in: $value" >&2; return 1 ;;
  esac
  case "$value" in
    *"$required") ;;
    *) echo "required JVM flags must come last in: $value" >&2; return 1 ;;
  esac
  for token in $required; do
    if [ "$(count_token "$token" "$value")" != 1 ]; then
      echo "expected exactly one $token in: $value" >&2
      return 1
    fi
  done
}

unset D4_DRIVER_JAVA_OPTS D4_DRIVER_EXTRA_JAVA_OPTIONS
assert_driver_opts "$(driver_extra_java_options)"

export D4_DRIVER_JAVA_OPTS="-Dfoo=bar -XX:+UseG1GC -XX:-UseParallelGC -XX:+UseCodeCacheFlushing"
merged="$(driver_extra_java_options)"
assert_driver_opts "$merged"
case " $merged " in
  *" -Dfoo=bar "*) ;;
  *) echo "custom driver option was not preserved: $merged" >&2; exit 1 ;;
esac

export D4_DRIVER_JAVA_OPTS='-Dname="a b"'
merged="$(driver_extra_java_options)"
assert_driver_opts "$merged"
case "$merged" in
  "'-Dname=a b' "*) ;;
  *) echo "quoted custom driver option was not preserved: $merged" >&2; exit 1 ;;
esac

unset D4_DRIVER_JAVA_OPTS
export D4_DRIVER_EXTRA_JAVA_OPTIONS="-Dlegacy=true -XX:+UseG1GC"
merged="$(driver_extra_java_options)"
assert_driver_opts "$merged"
case " $merged " in
  *" -Dlegacy=true "*) ;;
  *) echo "legacy custom driver option was not preserved: $merged" >&2; exit 1 ;;
esac

export D4_DRIVER_JAVA_OPTS="'unterminated"
unset D4_DRIVER_EXTRA_JAVA_OPTIONS
assert_driver_opts "$(driver_extra_java_options 2>/dev/null)"
