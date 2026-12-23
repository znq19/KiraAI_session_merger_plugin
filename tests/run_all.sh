#!/bin/sh
# Run every suite; exit non-zero if any fails (do NOT swallow exit codes via pipes).
set -e
cd "$(dirname "$0")/.."
fail=0
for f in tests/test_*.py; do
  echo "=== $f"
  log="$(mktemp)"
  if python3 "$f" >"$log" 2>&1; then
    tail -1 "$log"
  else
    cat "$log"
    fail=1
  fi
  rm -f "$log"
done
if [ "$fail" -ne 0 ]; then
  echo "SOME SUITES FAILED"
  exit 1
fi
echo "ALL SUITES PASSED"
