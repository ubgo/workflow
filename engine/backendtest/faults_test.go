package backendtest_test

import (
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// The suite judges every backend, so the suite itself is tested here: a table
// of faults, each one promise of a backend broken over a correct backend, and
// for each fault the cases that must refuse it. A fault runs alone, in a
// process of its own, since a case that fails fails its whole test binary.
//
// A new case needs a fault here, or TestEveryCaseHasAFault says that nothing
// shows it can fail.

// fault is one broken promise.
type fault struct {
	name  string
	cases []string // each of them fails under the fault
	// on returns the changed behaviour over b, a fresh one for each backend.
	on func(b *memory.Backend) on
}

// faults are the tables of the files beside this one.
var faults = slices.Concat(
	createFaults,
	getFaults,
	claimFaults,
	keyFaults,
	settleFaults,
	cancelFaults,
	resetFaults,
	operatorFaults,
	signalFaults,
	journalFaults,
	changeFaults,
	continueFaults,
	groupFaults,
	childFaults,
	childAgainFaults,
	childTableFaults,
	savedFaults,
	oldgenFaults,
	oldgenAttemptFaults,
	pruneFaults,
	limitFaults,
	limitWaitFaults,
	limitOfferFaults,
	limitEngineFaults,
	scheduleFaults,
	tickFaults,
	versionFaults,
	nodeFaults,
	abilityFaults,
	aliasFaults,
	workerFaults,
	countFaults,
	inlineFaults,
	promiseFaults,
	pairFaults,
)

// faultEnv names the fault a child process runs.
const faultEnv = "WF_BACKEND_FAULT"

func suiteOf(t *testing.T, f fault) {
	backendtest.Suite(t, backendtest.Harness{New: func(_ *testing.T, c clock.Clock) backend.Backend {
		b := memory.New(memory.WithClock(c))
		o := f.on(b)
		if o.store != nil {
			return o.store
		}
		return &faulty{Backend: b, on: o}
	}, Inline: func(be backend.Backend) journal.InlineStore {
		if w, ok := be.(*faulty); ok {
			return faultyInline{w.Inline(), w.on}
		}
		return be.(interface{ Inline() journal.InlineStore }).Inline()
	}})
}

// TestFaulty runs the suite on the backend with the fault the environment
// names: TestEveryFaultFails starts it.
func TestFaulty(t *testing.T) {
	name := os.Getenv(faultEnv)
	i := slices.IndexFunc(faults, func(f fault) bool { return f.name == name })
	if name == "" || i < 0 {
		t.Skipf("no fault %q: TestEveryFaultFails runs this test", name)
	}
	suiteOf(t, faults[i])
}

// The wrapper itself breaks nothing: with no fault every case passes, so what
// a fault fails is the fault's doing.
func TestWrapperBreaksNothing(t *testing.T) {
	suiteOf(t, fault{on: func(*memory.Backend) on { return on{} }})
}

// A backend with the methods of Backend and no ability passes: what a
// case needs beyond them it asks for, and is skipped.
func TestSuiteOnABackendWithoutAbilities(t *testing.T) {
	backendtest.Suite(t, backendtest.Harness{New: func(_ *testing.T, c clock.Clock) backend.Backend {
		return struct{ backend.Backend }{memory.New(memory.WithClock(c))}
	}})
}

// skipEnv names the case that a child process of TestSuiteKnowsWhatItSkips
// leaves out.
const skipEnv = "WF_BACKEND_SKIP"

// A skip of a case that the suite does not have fails it, also when -test.run
// leaves out every case. One of a case it has fails nothing.
func TestSuiteKnowsWhatItSkips(t *testing.T) {
	if name := os.Getenv(skipEnv); name != "" {
		backendtest.Suite(t, backendtest.Harness{
			New:  func(_ *testing.T, c clock.Clock) backend.Backend { return memory.New(memory.WithClock(c)) },
			Skip: map[string]string{name: "a reason"},
		})
		return
	}
	for name, known := range map[string]bool{backendtest.CaseNames()[0]: true, "create/renamed-since": false} {
		cmd := exec.Command(os.Args[0], "-test.count=1", "-test.timeout=100s", "-test.run", "^TestSuiteKnowsWhatItSkips$/^none$")
		cmd.Env = append(os.Environ(), skipEnv+"="+name)
		out, err := cmd.CombinedOutput()
		if (err == nil) != known || strings.Contains(string(out), name) == known {
			t.Errorf("a skip of %q, a case of the suite: %v: %v\n%s", name, known, err, out)
		}
	}
}

// TestEveryFaultFails: each fault, switched on alone, fails the cases that
// hold its promise.
func TestEveryFaultFails(t *testing.T) {
	seen := map[string]bool{}
	slots := make(chan struct{}, 8) // processes at once
	for _, f := range faults {
		if seen[f.name] || len(f.cases) == 0 {
			t.Fatalf("fault %q is named twice, or names no case", f.name)
		}
		seen[f.name] = true
		for _, c := range f.cases {
			t.Run(f.name+"/"+c, func(t *testing.T) {
				t.Parallel()
				slots <- struct{}{}
				defer func() { <-slots }()
				cmd := exec.Command(os.Args[0], "-test.count=1", "-test.timeout=100s", "-test.run", pattern("TestFaulty/"+c))
				cmd.Env = append(os.Environ(), faultEnv+"="+f.name)
				out, err := cmd.CombinedOutput()
				if err == nil {
					t.Fatalf("the case passes a backend with this fault")
				}
				if s := string(out); !strings.Contains(s, "--- FAIL: TestFaulty/"+c) || strings.Contains(s, "panic:") {
					t.Fatalf("the case did not fail by its own judgement: %v\n%s", err, s)
				}
			})
		}
	}
}

// pattern is the -test.run that matches one test by its full name.
func pattern(name string) string {
	parts := strings.Split(name, "/")
	for i, p := range parts {
		parts[i] = "^" + regexp.QuoteMeta(p) + "$"
	}
	return strings.Join(parts, "/")
}

// TestEveryCaseHasAFault: a case no fault fails may be one that cannot fail.
func TestEveryCaseHasAFault(t *testing.T) {
	names := backendtest.CaseNames()
	covered := map[string]bool{}
	for _, f := range faults {
		for _, c := range f.cases {
			covered[c] = true
			if !slices.Contains(names, c) {
				t.Errorf("fault %q names the case %q, which the suite does not have", f.name, c)
			}
		}
	}
	for i, n := range names {
		if !covered[n] {
			t.Errorf("no fault fails the case %q", n)
		}
		if slices.Index(names, n) != i {
			t.Errorf("two cases are named %q", n)
		}
	}
}
