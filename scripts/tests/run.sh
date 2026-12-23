#!/usr/bin/env bash
# Run the hermetic script tests (no AWS, Cloudflare, Docker or real secrets).
#   scripts/tests/run.sh
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rc=0
for t in "$HERE"/test-*.sh; do
  echo "== $(basename "$t")"
  bash "$t" || rc=1
done
[ "$rc" = 0 ] && echo "ALL TESTS PASSED" || echo "SOME TESTS FAILED"
exit "$rc"
