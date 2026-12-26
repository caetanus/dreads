#!/usr/bin/env bash
# Run the conformance battery: dub unit tests + the checks of every skin (test/d), side by
# side on two servers (1 and 4 shards) that serve all the skins, each in a database of its own.
#
#   test/run-conformance.sh            # build + unit tests + all the checks
#   test/run-conformance.sh --no-build # skip the dub builds
#   test/run-conformance.sh --no-unit  # skip dub test (unit)
#   test/run-conformance.sh --quick    # skip both build and unit tests
#   test/run-conformance.sh --redis    # and compare replies with a Redis 8 (docker image redis:8)
#
# Exit non-zero if any check (or the unit tests) failed.
set -u
cd "$(dirname "$0")/.." || exit 2

DO_BUILD=1; DO_UNIT=1; REDIS=0
for a in "$@"; do case "$a" in
  --no-build) DO_BUILD=0 ;;
  --no-unit)  DO_UNIT=0 ;;
  --quick)    DO_BUILD=0; DO_UNIT=0 ;;
  --redis)    REDIS=1 ;;
esac; done

PORT=${PORT:-7300}
DIR="$(mktemp -d)"
trap 'rm -rf "$DIR"' EXIT
SUMMARY=; FAILED=0

say() { printf '\n\033[1;36m== %s\033[0m\n' "$*"; }
result() { SUMMARY+=$(printf '  %-24s %s' "$1" "$2")$'\n'; [ "$2" = PASS ] || FAILED=1; }

if [ "$DO_BUILD" = 1 ]; then
  say "dub build"
  dub build || { echo "BUILD FAILED"; exit 2; }
  dub build --root=test/d --compiler=ldc2 -b tests || { echo "BUILD OF THE TESTS FAILED"; exit 2; }
fi
[ -x bin/dreads ] && [ -x bin/dtest ] || { echo "no bin/dreads or bin/dtest: build first"; exit 2; }

if [ "$DO_UNIT" = 1 ]; then
  say "dub test"
  # match the summary line itself, not a fixed tail window: dub's trailer
  # (blank lines around "OK!") shifts between versions
  if dub test 2>&1 | tee "$DIR/unit" | grep -qE "test\(s\) run, 0 failed"; then
    result unit PASS
  else
    tail -30 "$DIR/unit"; result unit FAIL
  fi
fi

say "the checks"
A=; [ "$REDIS" = 1 ] && A=redis
bin/dtest conformance bin/dreads "$DIR" "$PORT" $A && result checks PASS || result checks FAIL

say "SUMMARY"
printf '%s\n' "$SUMMARY"
[ "$FAILED" = 0 ] && echo "ALL CONFORMANCE PASSED" || echo "CONFORMANCE FAILURES ABOVE"
exit $FAILED
