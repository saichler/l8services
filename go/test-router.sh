#!/usr/bin/env bash
# Runs only the service router tests (plans/service-router.md). Based on test.sh,
# but it does not wait for a key press, write cover.html or open a browser, and
# it does not stop at the first failed test. The output is also saved to
# test-router.out, which git ignores.

# Fail on errors, including a failed go test that is piped to tee
set -eo pipefail
# The clean up below must only run in this script's directory
cd "$(dirname "${BASH_SOURCE[0]}")"

# clean up
rm -rf go.sum
rm -rf go.mod
rm -rf vendor

# fetch dependencies
go mod init
GOPROXY=direct GOPRIVATE=github.com go mod tidy
go mod vendor

# Run only the service router tests; -count=1 does not use cached results
go test -tags=unit -v -count=1 -run '^TestServiceRouter' ./tests/... 2>&1 | tee test-router.out

# go test also passes when no test matches, so check that some ran
if ! grep -q '^=== RUN   TestServiceRouter' test-router.out; then
  echo "FAILED: no service router tests ran"
  exit 1
fi
