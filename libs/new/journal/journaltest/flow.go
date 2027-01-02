package journaltest

import (
	"maps"
	"slices"
	"testing"
)

// FlowSuite proves what the contract promises a flow on a store: replay,
// retries, parking, the exact-match rule, signals, children, resets and
// generations. It runs flows inline, on the stores the harness makes.
func FlowSuite(t *testing.T, h Harness) {
	if h.Hosted != nil {
		for _, name := range unknownSkips(h.Hosted.Skip) {
			t.Errorf("Hosted.Skip names %q, which is no case of the suite: it was renamed or removed, or is misspelt", name)
		}
	}
	for _, group := range flowGroups() {
		t.Run(group.name, func(t *testing.T) { h.run(t, group.cases) })
	}
}

// flowGroup is the cases about one subject.
type flowGroup struct {
	name  string
	cases []suiteCase
}

func flowGroups() []flowGroup {
	return []flowGroup{
		{"calls", callCases},
		{"match", matchCases},
		{"signals", signalCases},
		{"answers", answerCases},
		{"children", childCases},
		{"reset", resetCases},
		{"stopped", stoppedCases},
		{"generations", generationCases},
	}
}

// unknownSkips are the names of skip that are no case of FlowSuite, in order.
func unknownSkips(skip map[string]string) []string {
	return slices.DeleteFunc(slices.Sorted(maps.Keys(skip)), func(name string) bool {
		return slices.ContainsFunc(flowGroups(), func(g flowGroup) bool {
			return slices.ContainsFunc(g.cases, func(c suiteCase) bool { return c.name == name })
		})
	})
}
