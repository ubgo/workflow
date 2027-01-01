#!/bin/sh
# Runs the tests of the modules above the engine on sqlstore: in SQLite files,
# then, with WFTEST_PG_DSN, on Postgres. Run from the repository root.
set -eu
WFTEST_ONSQL_DIR=$(mktemp -d)
export WFTEST_ONSQL_DIR
trap 'rm -rf "$WFTEST_ONSQL_DIR"' EXIT
sh sqlstore/enginetest/onsql/overlay.sh > "$WFTEST_ONSQL_DIR/overlay.json"
suites() {
	go test -overlay "$WFTEST_ONSQL_DIR/overlay.json" -count=1 -p 2 -timeout 15m \
		./undo ./update ./lib/... ./engine/libtest ./admin ./cli/e2e ./otel/sdktest ./sentry ./recorder
}
dsn=${WFTEST_PG_DSN:-} need=${WFTEST_NEED_PG:-}
unset WFTEST_PG_DSN WFTEST_NEED_PG
suites
# Suites that open too few stores, counted together, ran on memory after all.
[ "$(ls -d "$WFTEST_ONSQL_DIR"/runs* | wc -l)" -gt 100 ] || { echo "the suites opened too few stores in SQL"; exit 1; }
[ -n "$dsn" ] || { echo "WFTEST_PG_DSN is not set: not run on Postgres"; [ -z "$need" ]; exit; }
export WFTEST_PG_DSN="$dsn"
rc=0
suites || rc=$?
go test -count=1 -v -run TestDropTables ./sqlstore/enginetest/onsql || rc=$?
exit $rc
