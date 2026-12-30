#!/bin/sh
# Runs the benchmark, one system at a time, and prints
# Markdown rows. Each run creates its own database (or SQLite file) and
# drops it after. The Postgres admin DSN comes from BENCH_PG_DSN, or from
# the file named by BENCH_PG_DSN_FILE; it is never printed.
#
#   BENCH_PG_DSN_FILE=/path/to/dsn task bench > results.md             all parts
#   BENCH_PG_DSN_FILE=/path/to/dsn task bench -- wake limits           some parts
#   BENCH_REPEATS=3 ... task bench                  medians and ranges of three
#   BENCH_FLAGS='-jobs 500 -backlog 500' ...        flags added to every step
#
# The parts, in the order they run: insert-100k insert-1m e2e claim
# admission calls wake limits goroutines history fanout sqlite
# upgrade. The last measures v0.3 and the last v0.2 release side by side.
#
# A step that fails prints a FAILED row and its reason on stderr, the other
# steps still run, and the script then ends with status 1.
#
# On a shared machine run it inside the machine's limits, e.g.
# `testlock machine-limits run -- sh run.sh`.
set -u
cd "$(dirname "$0")" || exit 1
PARTS='insert-100k insert-1m e2e claim admission calls wake limits goroutines history fanout sqlite upgrade'
if [ $# -eq 0 ]; then
	# shellcheck disable=SC2086 # one word each
	set -- $PARTS
fi
for part in "$@"; do # before the first long run
	case " $PARTS " in
	*" $part "*) ;;
	*)
		echo "run.sh: unknown part $part; the parts are: $PARTS" >&2
		exit 2
		;;
	esac
done
if [ -z "${BENCH_PG_DSN:-}" ] && [ -n "${BENCH_PG_DSN_FILE:-}" ]; then
	BENCH_PG_DSN=$(cat "$BENCH_PG_DSN_FILE")
fi
export BENCH_PG_DSN
OUT=$(mktemp -d) || exit 1
trap 'rm -rf "$OUT"' EXIT
BIN=$OUT/bench
GOWORK=off go build -o "$BIN" . || exit 1
FAILED=0

# step runs the program once; head does it with the table's head first.
# BENCH_ENGINE_LOG names a file that collects the engine's own log lines.
step() {
	# shellcheck disable=SC2086 # several flags
	set -- "$@" -repeats "${BENCH_REPEATS:-1}" ${BENCH_FLAGS:-}
	echo "\$ bench $*" >&2
	if [ -n "${BENCH_ENGINE_LOG:-}" ]; then
		echo "{\"step\":\"$*\"}" >> "$BENCH_ENGINE_LOG"
		set -- "$@" -engine-log "$BENCH_ENGINE_LOG"
	fi
	"$BIN" "$@" || {
		FAILED=1
		echo "| FAILED: bench $* |"
	}
}
head() { step -header "$@"; }
# both runs one measurement on this tree, then on the last v0.2 release.
both() {
	step "$@"
	this=$BIN
	BIN=$OUT/v02
	[ "$1" != -header=true ] || shift
	step "$@"
	BIN=$this
}
title() { printf '\n## %s\n\n' "$1"; }

# inserts <jobs>: one and eight producers, sqlstore and River.
inserts() {
	title "insert, $1 jobs"
	head -scenario insert -system postgres -jobs "$1" -producers 1
	step -scenario insert -system river -jobs "$1" -producers 1
	step -scenario insert -system postgres -jobs "$1" -producers 8
	step -scenario insert -system river -jobs "$1" -producers 8
}

run() {
	case $1 in
	insert-100k) inserts 100000 ;;
	insert-1m) inserts 1000000 ;;
	e2e)
		title 'end-to-end jobs'
		# River twice: with its default pause between fetches, which bounds 16
		# workers at 160 jobs a second, and with a short one, which shows what
		# it does when its jobs are this small.
		head -scenario e2e -system postgres -jobs 100000 -backlog 0
		step -scenario e2e -system river -jobs 100000 -backlog 0
		step -scenario e2e -system river -jobs 100000 -backlog 0 -river-fetch 2ms
		step -scenario e2e -system postgres -jobs 100000 -backlog 1000000
		step -scenario e2e -system river -jobs 100000 -backlog 1000000
		step -scenario e2e -system river -jobs 100000 -backlog 1000000 -river-fetch 2ms
		;;
	claim)
		title 'claim beside a backlog (C5)'
		# A table each: the plan of the claim is printed under its row.
		head -scenario claim -system postgres -backlog 0
		for k in other same; do
			for b in 100000 1000000; do
				head -scenario claim -system postgres -backlog $b -kind $k
			done
		done
		head -scenario claim -system river
		;;
	admission)
		title 'admission under limits (C4)'
		head -scenario admission -system postgres -active 0 -jobs 10000
		step -scenario admission -system postgres -active 100000 -jobs 10000
		step -scenario admission -system river
		;;
	calls)
		title 'flows with calls'
		head -scenario calls -system postgres -runs 10000 -calls 10
		step -scenario calls -system river
		;;
	wake)
		title 'wake latency, signals from another process'
		head -scenario wake -system postgres -parked 1000 -wake notify
		step -scenario wake -system postgres -parked 1000 -wake poll
		step -scenario wake -system river
		;;
	limits)
		title 'one limit key'
		head -scenario limits -system postgres -runs 10000 -limit 10 -workers 8
		step -scenario limits -system river
		;;
	goroutines)
		title 'goroutine check'
		head -scenario goroutines -system memory -runs 10000 -calls 10 -frames 10,200
		step -scenario goroutines -system postgres -runs 10000 -calls 10 -frames 10,200
		step -scenario goroutines -system river
		;;
	history)
		title 'long history'
		head -scenario history -system postgres -marks 1000,2000,10000,20000 -output 200
		step -scenario history -system postgres -marks 1000,2000,10000,20000 -output 2048
		step -scenario history -system river
		;;
	fanout)
		title 'fan-out'
		head -scenario fanout -system postgres -items 1000 -workers 4 -pool 20
		step -scenario fanout -system postgres -items 10000 -workers 4 -pool 20 -lease 1m -together
		# The parent starts its children within one lease, so 100,000 get a
		# long one. With the default the start is cut off, given back and
		# tried again: more passes than -max-passes, or no end at all.
		step -scenario fanout -system postgres -items 100000 -workers 4 -pool 20 -lease 15m
		step -scenario fanout -system river
		;;
	upgrade)
		GOWORK=off go build -modfile=v02.mod -tags v02 -o "$OUT/v02" . || exit 1
		title 'v0.3 beside v0.2: insert'
		both -header=true -scenario insert -system postgres -jobs 100000 -producers 1
		both -scenario insert -system postgres -jobs 100000 -producers 8
		title 'v0.3 beside v0.2: end-to-end jobs'
		# Not 100,000: v0.2.8 ran 39,050 of them in the 30 minutes one phase has.
		both -header=true -scenario e2e -system postgres -jobs 10000
		title 'v0.3 beside v0.2: one limit key'
		both -header=true -scenario limits -system postgres -runs 10000 -limit 10 -workers 8
		title 'v0.3 beside v0.2: wake latency'
		both -header=true -scenario wake -system postgres -parked 1000 -wake notify
		both -scenario wake -system postgres -parked 1000 -wake poll
		;;
	sqlite)
		title 'SQLite: claim'
		head -scenario claim -system sqlite -backlog 0
		step -scenario claim -system sqlite -backlog 1000000 -kind other
		step -scenario claim -system sqlite -backlog 1000000 -kind same
		title 'SQLite: end-to-end jobs'
		head -scenario e2e -system sqlite -jobs 100000 -backlog 0
		step -scenario e2e -system sqlite -jobs 100000 -backlog 1000000
		title 'SQLite: flows with calls'
		head -scenario calls -system sqlite -runs 10000 -calls 10
		;;
	esac
}

echo '## machine and versions'
echo
"$BIN" -env -scenario none || exit 1
echo "- repeats: ${BENCH_REPEATS:-1}; with more than one, a number is the median (lowest to highest)"
for part in "$@"; do
	run "$part"
done
exit $FAILED
