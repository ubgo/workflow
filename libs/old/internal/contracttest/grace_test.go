package contracttest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A pass that is stopped waits for a call until it returns, also for one that ignores its
// ctx, however long after the grace. The body of a plain job is in no call: it has the grace,
// and is then left working.
func TestGraceIsForCodeInNoCall(t *testing.T) {
	const grace = 30 * time.Millisecond
	for name, c := range map[string]struct {
		call bool
	}{
		"a call":                  {call: true},
		"the body of a plain job": {},
	} {
		t.Run(name, func(t *testing.T) {
			began, free := make(chan struct{}), make(chan struct{})
			work := func() (string, error) { close(began); <-free; return "done", nil } // ignores its ctx
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (string, error) {
				if !c.call {
					return work()
				}
				return workflow.Run(ctx, "work", func(context.Context) (string, error) { return work() })
			})
			ctx, stop := context.WithCancel(bg)
			defer stop()
			ended := make(chan error, 1)
			st := journal.NewMemoryJournal()
			go func() {
				_, err := workflow.RunInline(ctx, fl, 1, workflow.Store(st), workflow.RunIDOf("r"), workflow.Grace(grace))
				ended <- err
			}()
			<-began
			stop()
			if !c.call {
				if err := <-ended; err == nil { // while it still works
					t.Error("a job that was left working has a result")
				}
				close(free)
				return
			}
			outlast(grace)
			select {
			case err := <-ended:
				t.Errorf("the pass ended while its call was at work: %v", err)
				close(free)
				return
			default:
			}
			close(free)
			<-ended
			v, err := st.View(bg, "r")
			if err != nil {
				t.Fatal(err)
			}
			if r := v.Records[0]; r.Status != journal.StatusDone {
				t.Errorf("the late answer of the call is %s, want it saved", r.Status)
			}
		})
	}
}
