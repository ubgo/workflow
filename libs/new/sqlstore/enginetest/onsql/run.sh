#!/bin/sh
# usage: run.sh [<i>/<n>]: runs the tests of the modules above the engine on sqlstore: in
# SQLite files, then, with WFTEST_PG_DSN, on Postgres. Run from the repository root.
# With a part it plays one of n: each test is in one part by its name, and the long tables
# are in every part, which takes its own rows of them (WF_PART).
set -eu
part=${1:-1/1}
i=${part%/*} n=${part#*/}
packages='./undo ./update ./lib/... ./engine/libtest ./admin ./cli/e2e ./otel/sdktest ./sentry ./recorder'
tables='TestMoneyIsGivenBackOnce TestWhatThePageAdvisesIsSo' # they read WF_PART
WFTEST_ONSQL_DIR=$(mktemp -d)
export WFTEST_ONSQL_DIR WF_PART="$part"
trap 'rm -rf "$WFTEST_ONSQL_DIR"' EXIT
sh sqlstore/enginetest/onsql/overlay.sh > "$WFTEST_ONSQL_DIR/overlay.json"
listed=$(go test -overlay "$WFTEST_ONSQL_DIR/overlay.json" -list '^(Test|Example|Fuzz)' $packages)
all=$(echo "$listed" | grep -E '^(Test|Example|Fuzz)' | sort -u)
for t in $tables; do
	echo "$all" | grep -qx "$t" || { echo "run.sh: no test $t: a renamed test needs its new name in the list of tables" >&2; exit 1; }
done
names=$(echo "$all" | grep -vxF "$(echo "$tables" | tr ' ' '\n')" | awk -v i="$i" -v n="$n" 'NR % n == i % n')
[ -n "$names" ]
echo "part $part: $(echo "$names" | wc -l) of $(echo "$all" | wc -l) names, and a share of $tables"
suites() {
	go test -overlay "$WFTEST_ONSQL_DIR/overlay.json" -count=1 -p 2 -timeout 30m \
		-run "^($(printf %s "$tables $names" | tr ' \n' '||'))\$" $packages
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
