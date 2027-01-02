package backendtest

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Harness tells the suite how to make the backend under test. Only New is
// required.
type Harness struct {
	// New returns an empty backend that reads the time from c, and from no other
	// clock: the suite moves c past leases, sleeps and days. A backend that takes
	// the time from its database needs a way to be given a clock in tests. One
	// that does not read c fails every case at once, and the message says so.
	// Close what the backend holds with t.Cleanup.
	New func(t *testing.T, c clock.Clock) backend.Backend
	// Inline returns the store that workflow.RunInline takes over the runs of a backend
	// that New made, such as the Inline method of package memory. Without it the cases
	// named inline/ are skipped: set it when your backend has such a store, or a worker may
	// take a run that RunInline is at.
	Inline func(be backend.Backend) journal.InlineStore
	// Parallel runs the cases side by side, as many at a time as go test's
	// -parallel allows. Set it only when each backend New returns shares no rows
	// with another.
	Parallel bool
	// Skip names the cases this backend does not run, each with the reason. A
	// case that needs an ability the backend does not have is skipped without it.
	// A name that is no case fails the suite, so a skip does not outlive a case
	// that was renamed.
	Skip map[string]string
}

// start is when every fake clock of the suite starts.
var start = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)

// Suite runs every case as a subtest, each on a new backend from h.New. Call it
// from a test of your backend: a backend is right when all cases pass or are
// skipped for an ability it does not have.
func Suite(t *testing.T, h Harness) {
	for _, name := range unknownSkips(h.Skip) {
		t.Errorf("Harness.Skip names %q, which is no case of the suite: it was renamed or removed, or is misspelt", name)
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if why, ok := h.Skip[c.name]; ok {
				t.Skip(why)
			}
			if h.Parallel {
				t.Parallel()
			}
			c.run(t, h)
		})
	}
}

// unknownSkips are the names of skip that are no case, in order.
func unknownSkips(skip map[string]string) []string {
	known := func(name string) bool {
		return slices.ContainsFunc(cases, func(c testCase) bool { return c.name == name })
	}
	return slices.DeleteFunc(slices.Sorted(maps.Keys(skip)), known)
}

// testCase is one rule of the suite and the test of it.
type testCase struct {
	name string
	run  func(t *testing.T, h Harness)
}

// cases are the tables of the files beside this one, in the order they run. A
// table has the name of its file, and most of its cases that name as a prefix.
var cases = slices.Concat(
	createCases,
	getCases,
	claimCases,
	keyCases,
	settleCases,
	cancelCases,
	resetCases,
	operatorCases,
	signalCases,
	journalCases,
	changeCases,
	continueCases,
	groupCases,
	childCases,
	childAgainCases,
	childTableCases,
	savedCases,
	oldgenCases,
	oldgenAttemptCases,
	oldgenWordCases,
	pruneCases,
	limitCases,
	limitWaitCases,
	limitOfferCases,
	limitEngineCases,
	scheduleCases,
	tickCases,
	versionCases,
	nodeCases,
	abilityCases,
	aliasCases,
	workerCases,
	countCases,
	inlineCases,
	promiseCases,
	pairCases,
)

// newBackend makes a backend on a fake clock and returns both.
func newBackend(t *testing.T, h Harness) (backend.Backend, *clock.Fake) {
	t.Helper()
	c := clock.NewFake(start)
	be := h.New(t, c)
	now, err := be.Now(context.Background())
	if err != nil {
		t.Fatalf("now: %v", err)
	}
	if !now.Equal(start) {
		t.Fatalf("the backend's clock says %v, and the one Harness.New was given says %v: a backend under test must read the clock it is given", now, start)
	}
	return be, c
}
