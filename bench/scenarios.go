//go:build !v02

package main

// systemNote follows a system's name in its rows.
const systemNote = ""

// scenarios are the rows of design 13.6 and the two criteria of the M3 exit
// (C4, C5), by the name -scenario takes.
var scenarios = map[string]scenario{
	"insert": {run: scenarioInsert, cols: []string{"jobs", "producers", "time", "jobs/s", "load start / end"}},
	"e2e": {run: scenarioE2E, cols: []string{"backlog", "jobs", "producers", "workers", "enqueue/s", "end-to-end jobs/s", "pickup p50", "p95", "p99", "max",
		"database CPU per job", "database CPUs busy", "duplicates", "backlog left", "seed time", "load start / end"}},
	"claim": {run: scenarioClaim, noRiver: "River has no claim call of its own to time",
		cols: []string{"backlog kind", "backlog rows", "claims", "runs per claim", "mean", "p50", "p99", "rows per claim", "seed time", "load start / end"}},
	"admission": {run: scenarioAdmission, noRiver: "River's open-source release has no limit per key",
		cols: []string{"active runs", "jobs", "workers", "enqueue/s", "end-to-end jobs/s", "slots held at start", "duplicates", "setup time", "load start / end"}},
	"calls": {run: scenarioCalls, noRiver: "River saves a job's steps when its attempt ends, not each as it finishes",
		cols: []string{"runs", "calls per run", "workers", "runs/s", "calls/s", "record rows written per call", "run rows written per call", "duplicates", "load start / end"}},
	"wake": {run: scenarioWake, noRiver: "a River job does not wait for a signal",
		cols: []string{"woken by", "parked runs", "poll", "send gap", "p50", "p95", "p99", "max", "under 100 ms", "load start / end"}},
	"limits": {run: scenarioLimits, noRiver: "River's open-source release has no limit per key",
		cols: []string{"runs", "limit", "workers", "slots per worker", "job time", "enqueue/s", "end-to-end jobs/s", "most at once", "breaches", "duplicates", "load start / end"}},
	"goroutines": {run: scenarioGoroutines, noRiver: "River has no such check",
		cols: []string{"runs", "calls per run", "frames", "CPU per call, check off", "check on", "the check", "one journal write", "the check against the write", "load start / end"}},
	"history": {run: scenarioHistory, noRiver: "River has no history a job reads back",
		cols: []string{"output size", "calls saved", "records read", "read of the history", "bytes read", "replay in the body", "whole pass", "one new call", "load start / end"}},
	"fanout": {run: scenarioFanout, noRiver: "River's open-source release has no parent and child jobs",
		cols: []string{"children", "end together", "workers", "slots per worker", "lease", "total time", "start of the children", "parent passes", "settles/s", "settle p50", "settle p99", "slowest settle",
			"bytes of the parent's history", "load start / end"}},
}
