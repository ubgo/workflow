package sdktest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	wfotel "github.com/ubgo/workflow/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// endsOf is how many ends of a flow's runs were counted at a status.
func (r *rig) endsOf(flow, status string) int64 {
	return r.sum(wfotel.MetricRunEnds, attribute.String(wfotel.AttrFlow, flow), attribute.String(wfotel.AttrRunStatus, status))
}

// statusOf is how many changes of a flow's runs to a status were counted.
func (r *rig) statusOf(flow, status string) int64 {
	return r.sum(wfotel.MetricRunStatus, attribute.String(wfotel.AttrFlow, flow), attribute.String(wfotel.AttrRunStatus, status))
}

// What the run counters count beside a run's own passes, as doc.go states it.
func TestRunCounters(t *testing.T) {
	setup := func(t *testing.T) (context.Context, *rig, *clock.Fake, *engine.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		t.Cleanup(cancel)
		fk := clock.NewFake(t0)
		r := newRig(t, wfotel.WithClock(fk))
		return ctx, r, fk, engine.New(memory.New(memory.WithClock(fk)), engine.Clock(fk), engine.Poll(5*time.Millisecond),
			engine.Observe(r.inst.Observer()), engine.Hook(r.inst.Hooks()))
	}
	parked := func(name string) workflow.Flow[item, item] {
		return workflow.Define(name, func(ctx workflow.Ctx, in item) (item, error) {
			return in, workflow.Sleep(ctx, "nap", time.Hour)
		})
	}
	until := func(t *testing.T, ctx context.Context, eng *engine.Engine, ref workflow.RunRef, s workflow.RunStatus) {
		t.Helper()
		for {
			row, err := eng.Get(ctx, ref)
			if err != nil && !errors.Is(err, workflow.ErrNotFound) {
				t.Fatal(err)
			}
			if err == nil && row.Status == s {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		if err := eng.Idle(ctx); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("a child cancelled with its parent", func(t *testing.T) {
		ctx, r, _, eng := setup(t)
		child := parked("lim-child")
		parent := workflow.Define("lim-parent", func(ctx workflow.Ctx, in item) (item, error) { return workflow.Call(ctx, "c", child, in) })
		startWorker(t, ctx, eng, 2, child, parent)
		h, err := parent.Start(ctx, eng, item{1})
		if err != nil {
			t.Fatal(err)
		}
		for r.statusOf("lim-child", "waiting") == 0 && ctx.Err() == nil {
			time.Sleep(2 * time.Millisecond)
		}
		until(t, ctx, eng, h.Ref(), workflow.StatusWaiting)
		if err := eng.Cancel(ctx, h.Ref()); err != nil {
			t.Fatal(err)
		}
		q, err := eng.Query(ctx, engine.RunQuery{Flow: "lim-child"})
		if err != nil || len(q.Runs) != 1 || q.Runs[0].Status != workflow.StatusCancelled {
			t.Fatalf("the child is not cancelled: %v %v", q.Runs, err)
		}
		if p, c := r.endsOf("lim-parent", "cancelled"), r.endsOf("lim-child", "cancelled"); p != 1 || c != 1 {
			t.Errorf("cancelled ends: parent %d, child %d; want 1 and 1", p, c)
		}
		if n := r.statusOf("lim-child", "created"); n != 1 {
			t.Errorf("created children %d, want 1", n)
		}
	})
	t.Run("CancelMatching", func(t *testing.T) {
		ctx, r, _, eng := setup(t)
		fl := parked("lim-match")
		startWorker(t, ctx, eng, 1, fl)
		h, err := fl.Start(ctx, eng, item{1})
		if err != nil {
			t.Fatal(err)
		}
		until(t, ctx, eng, h.Ref(), workflow.StatusWaiting)
		if n, err := eng.CancelMatching(ctx, engine.RunQuery{Flow: "lim-match", Limit: 10}); n != 1 || err != nil {
			t.Fatalf("cancelled %d, %v", n, err)
		}
		if n := r.endsOf("lim-match", "cancelled"); n != 1 {
			t.Errorf("cancelled ends %d, want 1", n)
		}
	})
	t.Run("failed, then cancelled", func(t *testing.T) {
		ctx, r, _, eng := setup(t)
		fl := doFlow("lim-failed", tries(workflow.Permanent(errors.New("no"))))
		startWorker(t, ctx, eng, 1, fl)
		h, err := fl.Start(ctx, eng, item{1})
		if err != nil {
			t.Fatal(err)
		}
		until(t, ctx, eng, h.Ref(), workflow.StatusFailed)
		if err := eng.Cancel(ctx, h.Ref()); err != nil {
			t.Fatal(err)
		}
		if f, c := r.endsOf("lim-failed", "failed"), r.endsOf("lim-failed", "cancelled"); f != 1 || c != 1 {
			t.Errorf("ends: failed %d, cancelled %d; doc.go says one of each", f, c)
		}
	})
	t.Run("a schedule's tick", func(t *testing.T) {
		ctx, r, fk, eng := setup(t)
		fl := doFlow("lim-tick", tries())
		w := eng.Worker()
		if err := w.Register(fl); err != nil {
			t.Fatal(err)
		}
		if err := w.Schedule(workflow.Schedule(fl, "beat", cron.Spec{Expr: "* * * * *"}, item{1})); err != nil {
			t.Fatal(err)
		}
		wctx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- w.Start(wctx) }()
		defer func() { stop(); <-done }()
		for r.endsOf("lim-tick", "done") == 0 && ctx.Err() == nil {
			fk.Advance(time.Minute)
			if err := eng.Idle(ctx); err != nil {
				t.Fatal(err)
			}
		}
		q, err := eng.Query(ctx, engine.RunQuery{Flow: "lim-tick"})
		if err != nil {
			t.Fatal(err)
		}
		if n := r.statusOf("lim-tick", "created"); n == 0 || n != int64(len(q.Runs)) {
			t.Errorf("created %d, want one for each of %d ticks", n, len(q.Runs))
		}
	})
}

// A try that fails after its pass was stopped is interrupted, not an error:
// the core saves nothing of it. One that fails by itself is an error.
func TestInterruptedTry(t *testing.T) {
	r := newRig(t, wfotel.WithErrorText())
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	fl := doFlow("otel-stop", func(ctx context.Context, _ item) (item, error) {
		stop()
		<-ctx.Done()
		return item{}, fmt.Errorf("sending: %w", ctx.Err())
	})
	if _, err := inline(r, ctx, fl, item{1}); err == nil {
		t.Fatal("the stopped run finished")
	}
	do, run := r.named("workflow.do charge"), r.named("workflow.flow otel-stop")
	if len(do) != 1 || len(run) != 1 {
		t.Fatalf("spans %v", r.ended())
	}
	if s := do[0]; str(t, s, wfotel.AttrCallOutcome) != "interrupted" || s.Status().Code != codes.Unset || len(s.Events()) != 1 {
		t.Errorf("interrupted try %v %v %v", s.Attributes(), s.Status(), s.Events())
	}
	if n := r.count(wfotel.MetricTryDuration, attribute.String(wfotel.AttrCallOutcome, "interrupted")); n != 1 {
		t.Errorf("interrupted samples %d", n)
	}
	if n := r.sum(wfotel.MetricCallRecords); n != 0 {
		t.Errorf("%d records: the core saved an interrupted try", n)
	}
	if str(t, run[0], wfotel.AttrRunLeft) != "stopped" {
		t.Errorf("run span %v", run[0].Attributes())
	}
	// a success is a success, stopped or not: the core saves it
	info := workflow.CallInfo{Run: "r", Pass: "p", Kind: journal.KindDo, Action: "late"}
	hooks := r.inst.Hooks()
	hooks.After(hooks.Before(ctx, info), info, workflow.CallResult{})
	if s := r.named("workflow.do late"); len(s) != 1 || str(t, s[0], wfotel.AttrCallOutcome) != "ok" {
		t.Errorf("a try that succeeded while stopping: %v", s)
	}
}

// Every flow a Call or a Spawn names is recorded by its name alone, whatever
// options the call has.
func TestChildActionIsTheFlow(t *testing.T) {
	r := newRig(t)
	child := doFlow("otel-kid", tries())
	fl := workflow.Define("otel-calls", func(ctx workflow.Ctx, in item) (item, error) {
		return workflow.Call(ctx, "c", child, in, workflow.Detach())
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	eng := engine.New(memory.New(), engine.Poll(5*time.Millisecond), engine.Observe(r.inst.Observer()))
	startWorker(t, ctx, eng, 2, fl, child)
	h, err := fl.Start(ctx, eng, item{1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(ctx); err != nil {
		t.Fatal(err)
	}
	if err := eng.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	if n := r.sum(wfotel.MetricCallRecords, attribute.String(wfotel.AttrCallKind, "call"), attribute.String(wfotel.AttrCallAction, "otel-kid")); n != 1 {
		t.Errorf("call records of the child's flow %d: %v", n, r.metrics()[wfotel.MetricCallRecords])
	}
}

// tryClock is a clock whose Now is set by the test, and may go back.
type tryClock struct {
	clock.Real
	at time.Time
}

func (c *tryClock) Now() time.Time { return c.at }

// What each number and time on a span and a metric is, told by notices alone.
func TestSpanFacts(t *testing.T) {
	clk := &tryClock{at: t0}
	r := newRig(t, wfotel.WithClock(clk), wfotel.WithErrorText())
	obs, hooks := r.inst.Observer(), r.inst.Hooks()
	running := workflow.Observed{Run: "r_f", Pass: "p_f", Flow: "facts", Version: 4, Generation: 2, Attempt: 3, Status: workflow.StatusRunning}
	obs(running)
	info := workflow.CallInfo{Run: "r_f", Pass: "p_f", Key: "a#0", Kind: journal.KindDo, Action: "a", Try: 5}
	clk.at = t0.Add(time.Second)
	ctx := hooks.Before(context.Background(), info)
	clk.at = t0.Add(4 * time.Second)
	hooks.After(ctx, info, workflow.CallResult{Err: errors.New("down")})
	clk.at = t0.Add(10 * time.Second)
	end := running
	end.Status, end.Left, end.Err, end.Call = workflow.StatusChanged, journal.PassSettled, errors.New("moved"), "a#0"
	obs(end)

	run, do := r.named("workflow.flow facts"), r.named("workflow.do a")
	if len(run) != 1 || len(do) != 1 {
		t.Fatalf("spans %v", r.ended())
	}
	for k, want := range map[string]string{wfotel.AttrFlowVersion: "4", wfotel.AttrRunGeneration: "2", wfotel.AttrRunAttempt: "3", wfotel.AttrRunStatus: "changed", wfotel.AttrErrorCall: "a#0"} {
		if got := str(t, run[0], k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
	if run[0].Status().Code != codes.Error || run[0].Status().Description != "moved" {
		t.Errorf("a changed run's status %v", run[0].Status())
	}
	if str(t, do[0], wfotel.AttrCallTry) != "5" {
		t.Errorf("try %v", do[0].Attributes())
	}
	// an error's event is at its own span's end, by the same clock
	if ev := run[0].Events(); len(ev) != 1 || !ev[0].Time.Equal(run[0].EndTime()) || !run[0].EndTime().Equal(t0.Add(10*time.Second)) {
		t.Errorf("run events %v, ended %v", ev, run[0].EndTime())
	}
	if ev := do[0].Events(); len(ev) != 1 || !ev[0].Time.Equal(do[0].EndTime()) || !do[0].EndTime().Equal(t0.Add(4*time.Second)) {
		t.Errorf("try events %v, ended %v", ev, do[0].EndTime())
	}
	data, ok := r.metrics()[wfotel.MetricTryDuration].(metricdata.Histogram[float64])
	if !ok || len(data.DataPoints) != 1 || data.DataPoints[0].Sum != 3 {
		t.Errorf("try duration %+v, want one of 3 s", data)
	}
}

// A lost pass's last activity never moves back, whatever order its tries'
// times are told in.
func TestLastActivityNeverMovesBack(t *testing.T) {
	clk := &tryClock{at: t0}
	r := newRig(t, wfotel.WithClock(clk))
	obs, hooks := r.inst.Observer(), r.inst.Hooks()
	obs(workflow.Observed{Run: "r_b", Pass: "p_b", Flow: "back", Status: workflow.StatusRunning})
	info := workflow.CallInfo{Run: "r_b", Pass: "p_b", Key: "a#0", Kind: journal.KindRun}
	clk.at = t0.Add(time.Minute)
	ctx := hooks.Before(context.Background(), info)
	clk.at = t0.Add(time.Second)
	hooks.After(ctx, info, workflow.CallResult{})
	if err := r.inst.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	run := r.named("workflow.flow back")
	if len(run) != 1 {
		t.Fatalf("spans %v", r.ended())
	}
	lost(t, run[0], t0.Add(time.Minute))
}

// A pass whose start is shown twice (a host's fault) keeps one open span: the
// first ends as lost, never left open.
func TestRepeatedStartEndsTheFirst(t *testing.T) {
	clk := clock.NewFake(t0)
	r := newRig(t, wfotel.WithClock(clk))
	o := workflow.Observed{Run: "r_t", Pass: "p_t", Flow: "twice", Status: workflow.StatusRunning}
	r.inst.Observer()(o)
	clk.Advance(time.Minute)
	r.inst.Observer()(o)
	ended := r.named("workflow.flow twice")
	if len(ended) != 1 {
		t.Fatalf("%d spans ended, want the first", len(ended))
	}
	lost(t, ended[0], t0)
}

// Event lines and kept signals are records that end no call.
func TestOnlyCallsAreCounted(t *testing.T) {
	r := newRig(t)
	for _, k := range []journal.Kind{journal.KindSignal, journal.KindEvent, journal.KindDo} {
		r.inst.Observer()(workflow.Observed{Run: "r_k", Pass: "p_k", Flow: "kinds", Record: journal.Record{Key: "k#0", Kind: k, Status: journal.StatusDone}})
	}
	if all, do := r.sum(wfotel.MetricCallRecords), r.sum(wfotel.MetricCallRecords, attribute.String(wfotel.AttrCallKind, "do")); all != 1 || do != 1 {
		t.Errorf("records %d, of them Do %d; want the Do alone", all, do)
	}
}

// Many runs on many slots, each with parallel calls: every try is under its
// own run's pass, every span ends on its own notice, and under -race the
// tables are shared safely.
func TestManyRunsManySlots(t *testing.T) {
	const runs, branches = 150, 4
	r := newRig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	eng := engine.New(memory.New(), engine.Poll(5*time.Millisecond), engine.Observe(r.inst.Observer()), engine.Hook(r.inst.Hooks()))
	fl := workflow.Define("otel-many", func(ctx workflow.Ctx, in item) (item, error) {
		var fs []*workflow.Future[item]
		for b := range branches {
			fs = append(fs, workflow.Go(ctx, func(ctx workflow.Ctx) (item, error) {
				return workflow.Run(ctx, fmt.Sprintf("b%d", b), func(context.Context) (item, error) { return in, nil })
			}))
		}
		for _, f := range fs {
			if _, err := f.Get(ctx); err != nil {
				return item{}, err
			}
		}
		return in, nil
	})
	startWorker(t, ctx, eng, 32, fl)
	var hs []*workflow.Handle[item]
	for n := range runs {
		h, err := fl.Start(ctx, eng, item{n})
		if err != nil {
			t.Fatal(err)
		}
		hs = append(hs, &h)
	}
	for _, h := range hs {
		if _, err := h.Result(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := eng.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	passes, calls := r.named("workflow.flow otel-many"), r.named("workflow.run")
	if len(passes) != runs || len(calls) != runs*branches {
		t.Fatalf("%d run spans and %d call spans, want %d and %d", len(passes), len(calls), runs, runs*branches)
	}
	of := map[string]int{}
	for i, p := range passes {
		if str(t, p, wfotel.AttrRunLeft) != "settled" {
			t.Errorf("run span %v", p.Attributes())
		}
		of[str(t, p, wfotel.AttrRun)] = i
	}
	for _, c := range calls {
		if i, ok := of[str(t, c, wfotel.AttrRun)]; !ok || !childOf(c, passes[i]) {
			t.Errorf("a call of run %s is not under its own pass", str(t, c, wfotel.AttrRun))
		}
	}
	if n := r.endsOf("otel-many", "done"); n != runs {
		t.Errorf("done runs %d", n)
	}
}
