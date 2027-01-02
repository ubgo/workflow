#!/bin/sh
# usage: part.sh <i>/<n> [go test flags]: runs one of n parts of this package's
# tests and Examples, on SQLite and, with WFTEST_PG_DSN, on Postgres. Every test is in exactly
# one part; the long ones come first, so they are spread. The money lives and those that
# workers play are not here: task test:lives.
set -eu
i=${1%/*} n=${1#*/}
shift
long='EngineKill Differential ForwardDifferential Flows FlowsThroughAWorker BackendConformance ClockSkew FiftyWorkers LostLink ClockGoesBack ForwardRace KillPostgres KillSQLite PrunesOfReusedKeys ChildStartsTakeOneLockOrder ResetTakesOneLockOrder PrunesAtOnce TheSecondTryTakesOneLockOrder Journal EveryWordOfRandomOrdersIsTrue EveryWordOfAChangedRunIsTrue AnUndoOfAReplacedChildSpeaksOfNoOther NoPlaceIsForgottenInACrowd'
all=$(go test -list '^(Test|Example)' . | grep -E '^(Test|Example)' | grep -vE '^Test(OrdersNeverChargeTwice|WorkersPlayLivesOnSQL$)')
for t in $long; do
	echo "$all" | grep -q "^Test$t\$" || { echo "part.sh: no test Test$t: a renamed test needs its new name in the list of long ones" >&2; exit 1; }
done
names=$({
	for t in $long; do echo "Test$t"; done
	echo "$all" | grep -vE "^Test($(echo "$long" | tr ' ' '|'))\$"
} | awk -v i="$i" -v n="$n" 'NR % n == i % n')
[ -n "$names" ]
echo "part $i of $n: $(echo "$names" | wc -l) of $(echo "$all" | wc -l) tests"
exec go test "$@" -run "^($(echo "$names" | paste -sd '|' -))\$" .
