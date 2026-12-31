package journaltest

import "testing"

// FlowSuite proves what the contract promises a flow on a store: replay,
// retries, parking, the exact-match rule, signals, children, resets and
// generations. It runs flows inline, on the stores the harness makes.
func FlowSuite(t *testing.T, h Harness) {
	for _, group := range []struct {
		name  string
		cases []suiteCase
	}{
		{"calls", callCases},
		{"match", matchCases},
		{"signals", signalCases},
		{"children", childCases},
		{"reset", resetCases},
		{"stopped", stoppedCases},
		{"generations", generationCases},
	} {
		t.Run(group.name, func(t *testing.T) { h.run(t, group.cases) })
	}
}
