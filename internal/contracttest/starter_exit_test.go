package contracttest

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// exitStarter is a host whose code ends the goroutine of the call that starts children.
type exitStarter struct{ stepStarter }

func (exitStarter) StartChildren(context.Context, journal.SpawnRequest) error {
	runtime.Goexit()
	return nil
}

// Such a call is over, so the pass does not wait for it: the branch that is blocked beside it
// is left behind after the grace.
func TestAStarterThatEndsItsGoroutineHoldsNoPass(t *testing.T) {
	kid := workflow.Define("kid", func(workflow.Ctx, string) (string, error) { return "", nil })
	free := make(chan struct{})
	defer close(free)
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		workflow.Go(ctx, func(workflow.Ctx) (string, error) { <-free; return "", nil })
		_, err := workflow.Spawn(ctx, "kids", kid, []string{"a"})
		return "out", err
	})
	st, now := journal.NewMemoryJournal(), time.Unix(1000, 0)
	b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"x"`), Now: now})
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan journal.PassResult, 1)
	go func() {
		ended <- fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Now: now, Grace: 10 * time.Millisecond, Starter: exitStarter{}})
	}()
	select {
	case res := <-ended:
		if res.End != journal.PassFailed {
			t.Errorf("the pass ended as %s: %v, want failed", res.End, res.Err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the pass waits for a call that is over")
	}
}
