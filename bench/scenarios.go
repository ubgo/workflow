//go:build !v02

package main

import "flag"

// systemNote follows a system's name in its rows.
const systemNote = ""

// scenarios are the scenarios of this tree. Each call makes new ones, so the
// flags of one invocation never reach another.
func scenarios() []entry {
	return []entry{
		{
			name:     "insert",
			scenario: &insert{},
			cols: []string{
				"jobs", "producers", "time", "jobs/s", "load start / end",
			},
		},
		{
			name:     "e2e",
			scenario: &e2e{},
			cols: []string{
				"backlog", "jobs", "producers", "workers", "enqueue/s", "end-to-end jobs/s",
				"pickup p50", "p95", "p99", "max", "database CPU per job", "database CPUs busy",
				"duplicates", "backlog left", "seed time", "load start / end",
			},
		},
		{
			name:     "claim",
			scenario: &claim{},
			noRiver:  "River has no claim call of its own to time",
			cols: []string{
				"backlog kind", "backlog rows", "claims", "runs per claim", "mean", "p50", "p99",
				"rows per claim", "seed time", "load start / end",
			},
		},
		{
			name:     "admission",
			scenario: &admission{},
			noRiver:  "River's open-source release has no limit per key",
			cols: []string{
				"active runs", "jobs", "workers", "enqueue/s", "end-to-end jobs/s",
				"slots held at start", "duplicates", "setup time", "load start / end",
			},
		},
		{
			name:     "calls",
			scenario: &calls{},
			noRiver:  "River saves a job's steps when its attempt ends, not each as it finishes",
			cols: []string{
				"runs", "calls per run", "workers", "runs/s", "calls/s", "record rows written per call",
				"run rows written per call", "duplicates", "load start / end",
			},
		},
		{
			name:     "wake",
			scenario: &wake{},
			noRiver:  "a River job does not wait for a signal",
			cols: []string{
				"woken by", "parked runs", "poll", "send gap", "p50", "p95", "p99", "max",
				"under 100 ms", "load start / end",
			},
		},
		{
			name:     "limits",
			scenario: &limits{},
			noRiver:  "River's open-source release has no limit per key",
			cols: []string{
				"runs", "limit", "workers", "slots per worker", "job time", "enqueue/s",
				"end-to-end jobs/s", "most at once", "breaches", "duplicates", "load start / end",
			},
		},
		{
			name:     "goroutines",
			scenario: &goroutines{},
			memory:   true,
			noRiver:  "River has no such check",
			cols: []string{
				"runs", "calls per run", "frames", "CPU per call, check off", "check on", "the check",
				"one journal write", "the check against the write", "load start / end",
			},
		},
		{
			name:     "history",
			scenario: &history{},
			noRiver:  "River has no history a job reads back",
			cols: []string{
				"output size", "calls saved", "records read", "read of the history", "bytes read",
				"replay in the body", "whole pass", "one new call", "load start / end",
			},
		},
		{
			name:     "fanout",
			scenario: &fanout{},
			noRiver:  "River's open-source release has no parent and child jobs",
			cols: []string{
				"children", "end together", "workers", "slots per worker", "lease", "total time",
				"start of the children", "parent passes", "settles/s", "settle p50", "settle p99",
				"slowest settle", "bytes of the parent's history", "load start / end",
			},
		},
	}
}

// unusedFlags adds nothing: every flag is read by a scenario of this program.
func unusedFlags(*flag.FlagSet) {}
