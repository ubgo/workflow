package engine_test

import (
	"context"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// shopBug is code of the app that panics.
func shopBug() { panic("a bug of the shop") }

// An observer that ends its goroutine has no panic to show: the line says what it did.
func TestTheLogSaysThatAnObserverEndedItsGoroutine(t *testing.T) {
	var hasLeft atomic.Bool
	r := newRig(t, engine.Observe(func(o journal.Observed) {
		if o.Status == journal.RunDone && hasLeft.CompareAndSwap(false, true) {
			runtime.Goexit()
		}
	}))
	var n atomic.Int32
	fl := plain("leaves", &n)
	r.worker(r.eng, defs(fl))
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "x"}); err != nil {
		t.Fatal(err)
	}
	r.eventually("the line is there", func() bool { return strings.Contains(r.log.String(), "an observer panicked") })
	if log := r.log.String(); !strings.Contains(log, `"panic":"it ended its goroutine`) {
		t.Errorf("the line does not say what the observer did: %s", log)
	}
}

// Each line of the log about a panic of the app's code has the panic's value, and where it
// came from.
func TestALoggedPanicHasItsStack(t *testing.T) {
	observer := func(at workflow.RunStatus) engine.Option {
		var hasPanicked atomic.Bool
		return engine.Observe(func(o journal.Observed) {
			if o.Status == at && hasPanicked.CompareAndSwap(false, true) {
				shopBug()
			}
		})
	}
	for _, c := range []struct {
		name string
		opt  engine.Option
		line string // the log line that tells of it
		on   string // the method of the backend that panics once
	}{
		{"an observer before the pass", observer(journal.RunRunning), "an observer panicked before the pass", ""},
		{"an observer at the end", observer(journal.RunDone), "an observer panicked", ""},
		{"a hook", engine.Hook(workflow.Hooks{After: func(context.Context, workflow.CallInfo, workflow.CallResult) { shopBug() }}), "a hook panicked", ""},
		{"the backend as it ends a run", engine.Grace(time.Second), "settle failed", "Settle"},
		{"the backend as it saves a call", engine.Grace(time.Second), "the pass gave the run back", "Put"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			var hasPanicked atomic.Bool
			r.eng = r.engineOn(&hooked{Backend: r.be, before: func(_ context.Context, method string) error {
				if method == c.on && hasPanicked.CompareAndSwap(false, true) {
					shopBug()
				}
				return nil
			}}, c.opt, engine.Lease(3*time.Second), engine.GiveBackDelay(time.Millisecond))
			fl := workflow.Define("stack", func(ctx workflow.Ctx, _ in) (int, error) {
				return workflow.Run(ctx, "one", func(context.Context) (int, error) { return 1, nil })
			})
			r.worker(r.eng, defs(fl))
			h, err := fl.Start(r.ctx, r.eng, in{ID: "x"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			r.eventually("the panic is logged", func() bool { return strings.Contains(r.log.String(), c.line) })
			for line := range strings.SplitSeq(r.log.String(), "\n") {
				if !strings.Contains(line, `"msg":"`+c.line) {
					continue
				}
				if !strings.Contains(line, "a bug of the shop") || c.on == "" && !strings.Contains(line, `"panic":"a bug of the shop"`) || !strings.Contains(line, `"stack":"`) || !strings.Contains(line, "shopBug") {
					t.Errorf("the line does not say where the panic came from: %s", line)
				}
			}
		})
	}
}
