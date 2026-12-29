#!/bin/sh
# Runs every scenario of the M3 benchmark, one system at a time, and prints
# Markdown rows. Each run creates its own database (or SQLite file) and
# drops it after. The Postgres admin DSN comes from BENCH_PG_DSN, or from
# the file named by BENCH_PG_DSN_FILE; it is never printed.
#
#   BENCH_PG_DSN_FILE=/path/to/dsn task bench > results.txt
#
# On a shared machine run it inside the machine's limits, e.g.
# `testlock machine-limits run -- sh run.sh`.
set -u
cd "$(dirname "$0")"
if [ -z "${BENCH_PG_DSN:-}" ] && [ -n "${BENCH_PG_DSN_FILE:-}" ]; then
	BENCH_PG_DSN=$(cat "$BENCH_PG_DSN_FILE")
fi
export BENCH_PG_DSN
OUT=$(mktemp -d) || exit 1
trap 'rm -rf "$OUT"' EXIT
BIN=$OUT/bench
GOWORK=off go build -o "$BIN" . || exit 1

# BENCH_ENGINE_LOG names a file that collects the engine's own log lines.
step() {
	echo "\$ bench $*" >&2
	if [ -n "${BENCH_ENGINE_LOG:-}" ]; then
		echo "{\"step\":\"$*\"}" >> "$BENCH_ENGINE_LOG"
		set -- "$@" -engine-log "$BENCH_ENGINE_LOG"
	fi
	"$BIN" "$@" || echo "| FAILED: bench $* |"
}

step -env -scenario insert -system postgres -jobs 1 -warmup 0
echo
echo "## insert"
echo "| scenario | system | jobs | producers | time | jobs/s | load start / end |"
echo "|---|---|---:|---:|---:|---:|---|"
for p in 1 8; do
	step -scenario insert -system postgres -jobs 100000 -producers $p
	step -scenario insert -system river -jobs 100000 -producers $p
done
step -scenario insert -system postgres -jobs 1000000 -producers 8
step -scenario insert -system river -jobs 1000000 -producers 8

echo
echo "## e2e"
echo "| scenario | system | backlog | jobs | producers | workers | enqueue/s | end-to-end jobs/s | pickup p50 | p95 | p99 | max | duplicates | backlog left | seed time | load start / end |"
echo "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|"
for b in 0 1000000; do
	step -scenario e2e -system postgres -jobs 100000 -backlog $b
	step -scenario e2e -system river -jobs 100000 -backlog $b
done

echo
echo "## claim (C5)"
echo "| scenario | system | backlog kind | backlog rows | claims | runs per claim | mean | p50 | p99 | rows per claim | seed time | load start / end |"
echo "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|"
step -scenario claim -system postgres -backlog 0
for k in other same; do
	for b in 100000 1000000; do
		step -scenario claim -system postgres -backlog $b -kind $k
	done
done

echo
echo "## admission (C4)"
echo "| scenario | system | active runs | jobs | workers | enqueue/s | end-to-end jobs/s | slots held at start | duplicates | setup time | load start / end |"
echo "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|"
for a in 0 100000; do
	step -scenario admission -system postgres -active $a -jobs 10000
done

echo
echo "## calls"
echo "| scenario | system | runs | calls per run | workers | runs/s | calls/s | journal writes per call | duplicates | load start / end |"
echo "|---|---|---:|---:|---:|---:|---:|---|---:|---|"
step -scenario calls -system postgres -runs 10000 -calls 10

echo
echo "## SQLite"
step -scenario claim -system sqlite -backlog 0
step -scenario claim -system sqlite -backlog 1000000 -kind other
step -scenario claim -system sqlite -backlog 1000000 -kind same
step -scenario e2e -system sqlite -jobs 100000 -backlog 0
step -scenario e2e -system sqlite -jobs 100000 -backlog 1000000
step -scenario calls -system sqlite -runs 10000 -calls 10
