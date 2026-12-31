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
			cols:     insertCols,
		},
		{
			name:     "e2e",
			scenario: &e2e{},
			cols:     e2eCols,
		},
		{
			name:     "claim",
			scenario: &claim{},
			noRiver:  "River has no claim call of its own to time",
			cols:     claimCols,
		},
		{
			name:     "admission",
			scenario: &admission{},
			noRiver:  "River's open-source release has no limit per key",
			cols:     admissionCols,
		},
		{
			name:     "calls",
			scenario: &calls{},
			noRiver:  "River saves a job's steps when its attempt ends, not each as it finishes",
			cols:     callsCols,
		},
		{
			name:     "wake",
			scenario: &wake{},
			noRiver:  "a River job does not wait for a signal",
			cols:     wakeCols,
		},
		{
			name:     "limits",
			scenario: &limits{},
			noRiver:  "River's open-source release has no limit per key",
			cols:     limitsCols,
		},
		{
			name:     "goroutines",
			scenario: &goroutines{},
			memory:   true,
			noRiver:  "River has no such check",
			cols:     goroutinesCols,
		},
		{
			name:     "history",
			scenario: &history{},
			noRiver:  "River has no history a job reads back",
			cols:     historyCols,
		},
		{
			name:     "fanout",
			scenario: &fanout{},
			noRiver:  "River's open-source release has no parent and child jobs",
			cols:     fanoutCols,
		},
	}
}

// unusedFlags adds nothing: every flag is read by a scenario of this program.
func unusedFlags(*flag.FlagSet) {}
