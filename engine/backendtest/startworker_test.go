package backendtest_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/memory"
)

// watchedTest is a test whose failures and cleanups are kept, not carried out.
type watchedTest struct {
	testing.TB
	failures []string
	cleanups []func()
}

func (w *watchedTest) Errorf(format string, args ...any) {
	w.failures = append(w.failures, fmt.Sprintf(format, args...))
}

func (w *watchedTest) Cleanup(fn func()) { w.cleanups = append(w.cleanups, fn) }

// The worker runs what it got until the test ends, and a second stop is nothing.
func TestStartWorkerDrainsAtTheEnd(t *testing.T) {
	test := &watchedTest{TB: t}
	double := workflow.Define("double", func(_ workflow.Ctx, n int) (int, error) { return 2 * n, nil })
	eng := engine.New(memory.New())
	w := eng.Worker()
	if err := w.Register(double); err != nil {
		t.Fatal(err)
	}
	stop := backendtest.StartWorker(test, w)
	run, err := double.Start(t.Context(), eng, 21)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := run.Result(t.Context()); err != nil || out != 42 {
		t.Errorf("the run gave %d and %v, want 42", out, err)
	}
	for _, fn := range test.cleanups {
		fn()
	}
	stop()
	if len(test.cleanups) != 1 || len(test.failures) != 0 {
		t.Errorf("%d cleanups and the failures %q, want one cleanup that fails nothing", len(test.cleanups), test.failures)
	}
}

// An error of Start is not lost: the engine here runs no worker.
func TestStartWorkerTellsTheErrorOfStart(t *testing.T) {
	test := &watchedTest{TB: t}
	backendtest.StartWorker(test, engine.New(memory.New(), engine.StartOnly()).Worker())()
	if len(test.failures) != 1 || !strings.Contains(test.failures[0], "the worker's Start: ") {
		t.Errorf("the failures are %q, want the error of Start", test.failures)
	}
}
