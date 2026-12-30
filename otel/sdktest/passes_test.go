package sdktest

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	wfotel "github.com/ubgo/workflow/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// byLeft are the ended run spans of flow by how their pass left; two with the
// same end fail the test.
func byLeft(t *testing.T, r *rig, flow string) map[string]sdktrace.ReadOnlySpan {
	t.Helper()
	out := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range r.named("workflow.flow " + flow) {
		if _, has := attr(s, wfotel.AttrRunLost); has {
			t.Errorf("a pass whose end was shown is marked lost: %v", s.Attributes())
			continue
		}
		left := str(t, s, wfotel.AttrRunLeft)
		if out[left] != nil {
			t.Errorf("two spans ended %q", left)
		}
		out[left] = s
	}
	return out
}

// Two passes of one run overlap in one process, told by notices and hook
// calls alone: each span ends once, on its own end, and each try is a child
// of its own pass, whichever pass started last.
func TestOverlappingPassNotices(t *testing.T) {
	clk := clock.NewFake(t0)
	r := newRig(t, wfotel.WithClock(clk))
	obs, hooks := r.inst.Observer(), r.inst.Hooks()
	notice := func(pass string, s workflow.RunStatus, left journal.PassLeft) {
		clk.Advance(time.Second)
		obs(workflow.Observed{Run: "r_o", Pass: pass, Flow: "over", Generation: 1, Attempt: 1, Status: s, Left: left})
	}
	call := func(pass, key string) {
		info := workflow.CallInfo{Run: "r_o", Pass: pass, Key: key, Kind: journal.KindDo, Action: key}
		hooks.After(hooks.Before(context.Background(), info), info, workflow.CallResult{})
	}
	notice("p_a", workflow.StatusRunning, "")
	call("p_a", "a1")
	notice("p_b", workflow.StatusRunning, "")
	if n := len(r.named("workflow.flow over")); n != 0 {
		t.Fatalf("pass B's start ended %d spans", n)
	}
	call("p_a", "a2")
	call("p_b", "b1")
	notice("", workflow.StatusCancelled, "") // an operator's notice: no pass's
	notice("p_a", "", journal.PassLeaseLost)
	aEnd := clk.Now()
	if n := len(r.named("workflow.flow over")); n != 1 {
		t.Fatalf("%d spans ended on A's end, want 1", n)
	}
	call("p_a", "a3")                      // A's end came already
	notice("", workflow.StatusRunning, "") // names no pass: opens nothing
	call("", "none")
	call("p_never", "stranger")
	call("p_b", "b2")
	notice("p_a", "", journal.PassLeaseLost)
	notice("p_never", "", journal.PassGaveBack)
	notice("", "", journal.PassStopped)
	notice("p_b", workflow.StatusDone, journal.PassSettled)
	bEnd := clk.Now()

	ends := byLeft(t, r, "over")
	a, b := ends["lease lost"], ends["settled"]
	if len(ends) != 2 || a == nil || b == nil {
		t.Fatalf("run spans %v", ends)
	}
	if !a.EndTime().Equal(aEnd) || !b.EndTime().Equal(bEnd) {
		t.Errorf("A ended %v, want %v; B %v, want %v", a.EndTime(), aEnd, b.EndTime(), bEnd)
	}
	if _, has := attr(a, wfotel.AttrRunStatus); has || str(t, b, wfotel.AttrRunStatus) != "done" {
		t.Errorf("A %v, B %v", a.Attributes(), b.Attributes())
	}
	if len(a.Events())+len(b.Events()) != 0 {
		t.Errorf("an operator's notice touched a pass's span: A %v, B %v", a.Events(), b.Events())
	}
	for name, parent := range map[string]sdktrace.ReadOnlySpan{"a1": a, "a2": a, "b1": b, "b2": b, "a3": nil, "none": nil, "stranger": nil} {
		s := r.named("workflow.do " + name)
		switch {
		case len(s) != 1:
			t.Errorf("%s: %d spans", name, len(s))
		case parent == nil && s[0].Parent().IsValid():
			t.Errorf("%s, of no open pass, has a parent", name)
		case parent != nil && !childOf(s[0], parent):
			t.Errorf("%s is not a child of its own pass", name)
		}
	}
	if err := r.inst.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(r.named("workflow.flow over")); n != 2 {
		t.Errorf("%d run spans after Shutdown, want 2", n)
	}
}

// A lost pass's last activity moves by its own tries, never by those of the
// pass that overlaps it.
func TestLastActivityIsThePasssOwn(t *testing.T) {
	clk := clock.NewFake(t0)
	r := newRig(t, wfotel.WithClock(clk))
	obs, hooks := r.inst.Observer(), r.inst.Hooks()
	obs(workflow.Observed{Run: "r_o", Pass: "p_a", Flow: "over", Status: workflow.StatusRunning})
	obs(workflow.Observed{Run: "r_o", Pass: "p_b", Flow: "over", Status: workflow.StatusRunning})
	clk.Advance(time.Minute)
	info := workflow.CallInfo{Run: "r_o", Pass: "p_b", Key: "x#0", Kind: journal.KindRun}
	hooks.After(hooks.Before(context.Background(), info), info, workflow.CallResult{})
	if err := r.inst.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	ended := r.named("workflow.flow over")
	if len(ended) != 2 {
		t.Fatalf("%d run spans, want 2", len(ended))
	}
	lost(t, ended[0], t0)
	lost(t, ended[1], t0.Add(time.Minute))
}

// The engine runs two passes of one run in one process at once: pass A loses
// its lease while its call keeps running, pass B claims the run and settles
// it. Each pass's span ends once, on its own end, and holds its own calls.
func TestOverlappingPassesOnTheEngine(t *testing.T) {
	const lease = 30 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	fk := clock.NewFake(t0)
	r := newRig(t, wfotel.WithClock(fk))
	left := make(chan journal.PassLeft, 2) // how each pass ended, once its span has
	eng := engine.New(memory.New(memory.WithClock(fk)), engine.Poll(10*time.Millisecond), engine.Clock(fk), engine.Lease(lease),
		engine.Observe(r.inst.Observer()), engine.Hook(r.inst.Hooks()), engine.Observe(func(o workflow.Observed) {
			if o.Left != "" {
				left <- o.Left
			}
		}))
	var tries atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	fl := workflow.Define("overlap", func(ctx workflow.Ctx, in item) (item, error) {
		return workflow.Run(ctx, "slow", func(context.Context) (item, error) {
			if tries.Add(1) == 1 {
				close(entered)
				<-release // A's call ignores its ctx: it runs on after the lease is lost
			}
			return item{N: 1}, nil
		})
	})
	w := eng.Worker(engine.Slots(2))
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	wctx, stop := context.WithCancel(ctx)
	errc := make(chan error, 1)
	go func() { errc <- w.Start(wctx) }()
	free := func() { // lets A's call go, so a failed test ends too
		select {
		case <-release:
		default:
			close(release)
		}
	}
	defer func() { free(); stop(); <-errc }()
	if _, err := fl.Start(ctx, eng, item{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("pass A never ran its call")
	}
	wait := func(want journal.PassLeft) {
		t.Helper()
		select {
		case got := <-left:
			if got != want {
				t.Fatalf("a pass ended %q, want %q next: %v", got, want, r.ended())
			}
		case <-ctx.Done():
			t.Fatalf("no pass ended %q: %v", want, r.ended())
		}
	}
	fk.Advance(lease + time.Second) // A fences itself; the store's lease ends
	eng.Wake()                      // to claim the run again, though the loop may have looked just before
	wait(journal.PassSettled)       // pass B, while A still runs
	if n := len(r.named("workflow.flow overlap")); n != 1 {
		t.Fatalf("%d run spans ended while pass A runs, want B's alone", n)
	}
	fk.Advance(time.Second) // so A ends after B by the clock too
	free()
	wait(journal.PassLeaseLost)
	if err := eng.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.inst.Shutdown(ctx); err != nil { // a span left open would end here, marked lost
		t.Fatal(err)
	}
	ends := byLeft(t, r, "overlap")
	a, b := ends["lease lost"], ends["settled"]
	if len(ends) != 2 || a == nil || b == nil {
		t.Fatalf("run spans %v", ends)
	}
	if str(t, a, wfotel.AttrRun) != str(t, b, wfotel.AttrRun) || !a.StartTime().Before(b.StartTime()) || !b.EndTime().Before(a.EndTime()) {
		t.Errorf("the passes did not overlap: A %v to %v, B %v to %v", a.StartTime(), a.EndTime(), b.StartTime(), b.EndTime())
	}
	calls := r.named("workflow.run")
	if len(calls) != 2 { // B's try ended first
		t.Fatalf("%d call spans, want 2", len(calls))
	}
	if !childOf(calls[0], b) || !childOf(calls[1], a) {
		t.Errorf("a call is not under its own pass: B's %v, A's %v", calls[0].Parent(), calls[1].Parent())
	}
}
