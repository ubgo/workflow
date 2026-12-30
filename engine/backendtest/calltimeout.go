package backendtest

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
)

func init() {
	register("child/call-gives-up-at-its-timeout", callTimeout)
}

// callTimeout runs real flows on an engine: a parent calls, for a day at most, a
// child that waits for a signal nobody sends. Both wait until a second before the
// day is over. At its end the parent is due, its Call says ErrTimeout, and the
// child is cancelled at once: the parent goes on, so it is not its end that
// stops the child.
func callTimeout(t *testing.T, h Harness) {
	const day = 24 * time.Hour
	f := newFixture(t, h)
	f.fake()
	f.need(backend.CapView) // the child is found in the parent's history
	goOn, never := workflow.NewSignal[string]("go-on"), workflow.NewSignal[string]("never")
	child := workflow.Define("ct-child", func(c workflow.Ctx, _ string) (string, error) {
		return workflow.Wait(c, "never", never)
	}, workflow.Accepts(never))
	parent := workflow.Define("ct-parent", func(c workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(c, "child", child, in, workflow.Timeout(day))
		if !errors.Is(err, workflow.ErrTimeout) {
			return "", err
		}
		return workflow.Wait(c, "go-on", goOn)
	}, workflow.Accepts(goOn))
	ctx, cancel := context.WithTimeout(f.ctx, time.Minute)
	defer cancel()
	eng := engine.New(f.be, engine.Clock(f.clk), engine.Log(io.Discard))
	w := eng.Worker()
	f.no("register", w.Register(child, parent))
	ended := make(chan struct{})
	go func() { defer close(ended); _ = w.Start(ctx) }()
	defer func() { cancel(); <-ended }()
	hd, err := parent.Start(ctx, eng, "x")
	f.no("start", err)
	f.no("idle", eng.Idle(ctx))
	v, err := history.Read(ctx, eng.Backend(), hd.Ref())
	f.no("read the parent", err)
	if len(v.Children) != 1 {
		t.Fatalf("the call started %+v, want one child", v.Children)
	}
	kid := v.Children[0].Run
	fk := f.clk.(*clock.Fake)
	fk.Advance(day - time.Second)
	f.no("idle", eng.Idle(ctx))
	f.status(hd.Ref().ID, workflow.StatusWaiting)
	f.status(kid, workflow.StatusWaiting)
	fk.Advance(time.Second)
	f.no("idle", eng.Idle(ctx))
	f.status(kid, workflow.StatusCancelled)
	info, err := hd.Info(ctx)
	f.no("info", err)
	if info.Status != workflow.StatusWaiting || info.WaitingFor != "signal go-on" {
		t.Fatalf("the parent is %s for %q, want it told, and waiting for go-on", info.Status, info.WaitingFor)
	}
	f.no("send", workflow.Send(ctx, eng, hd.Ref(), goOn, "gave up"))
	if out, err := hd.Result(ctx); err != nil || out != "gave up" {
		t.Fatalf("the parent ended with %q, %v", out, err)
	}
}
