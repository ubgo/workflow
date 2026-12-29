package sdktest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	wfotel "github.com/ubgo/workflow/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type item struct{ N int }

// act is an Action from a function.
type act struct {
	name string
	fn   func(context.Context, item) (item, error)
}

func (a act) Name() string                                   { return a.name }
func (a act) Run(ctx context.Context, in item) (item, error) { return a.fn(ctx, in) }

// tries answers each try in turn with the next error; nil after the list.
func tries(errs ...error) func(context.Context, item) (item, error) {
	var n atomic.Int32
	return func(_ context.Context, in item) (item, error) {
		i := int(n.Add(1)) - 1
		if i < len(errs) && errs[i] != nil {
			return item{}, errs[i]
		}
		return item{N: in.N + 1}, nil
	}
}

func doFlow(name string, fn func(context.Context, item) (item, error), opts ...workflow.CallOption) workflow.Flow[item, item] {
	return workflow.Define(name, func(ctx workflow.Ctx, in item) (item, error) {
		return workflow.Do(ctx, "charge", act{"charge", fn}, in, opts...)
	})
}

func str(t *testing.T, s sdktrace.ReadOnlySpan, key string) string {
	t.Helper()
	v, ok := attr(s, key)
	if !ok {
		t.Fatalf("span %q has no %s", s.Name(), key)
	}
	return v.Emit()
}

// childOf reports whether span is a child of parent, in its trace.
func childOf(span, parent sdktrace.ReadOnlySpan) bool {
	return span.Parent().SpanID() == parent.SpanContext().SpanID() && span.SpanContext().TraceID() == parent.SpanContext().TraceID()
}

func TestDoSpanInline(t *testing.T) {
	r := newRig(t)
	if _, err := inline(r, context.Background(), doFlow("otel-do", tries()), item{1}); err != nil {
		t.Fatal(err)
	}
	do, run := r.named("workflow.do charge"), r.named("workflow.flow otel-do")
	if len(do) != 1 || len(run) != 1 {
		t.Fatalf("spans %d do, %d run: %v", len(do), len(run), r.ended())
	}
	s := do[0]
	for k, want := range map[string]string{
		wfotel.AttrCallKey: "charge#0", wfotel.AttrCallKind: "do", wfotel.AttrCallAction: "charge",
		wfotel.AttrCallTry: "0", wfotel.AttrCallOutcome: "ok",
	} {
		if got := str(t, s, k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
	id := str(t, s, wfotel.AttrRun)
	if !strings.HasPrefix(id, "r_") || str(t, run[0], wfotel.AttrRun) != id {
		t.Errorf("run %q, run span's %q", id, str(t, run[0], wfotel.AttrRun))
	}
	for k, want := range map[string]string{
		wfotel.AttrFlow: "otel-do", wfotel.AttrRunStatus: "done", wfotel.AttrRunGeneration: "1", wfotel.AttrRunAttempt: "1", wfotel.AttrFlowVersion: "1",
	} {
		if got := str(t, run[0], k); got != want {
			t.Errorf("run span %s = %q, want %q", k, got, want)
		}
	}
	if s.Status().Code != codes.Unset || run[0].Status().Code != codes.Unset {
		t.Errorf("status %v, run %v", s.Status(), run[0].Status())
	}
	if !childOf(s, run[0]) {
		t.Error("the Do's span is not a child of the run's span")
	}
	if run[0].Parent().IsValid() {
		t.Error("the run's span has a parent")
	}
	if n := r.count(wfotel.MetricTryDuration, attribute.String(wfotel.AttrCallKind, "do"), attribute.String(wfotel.AttrCallOutcome, "ok"), attribute.String(wfotel.AttrCallAction, "charge")); n != 1 {
		t.Errorf("try duration samples %d", n)
	}
}

func TestRetrySpans(t *testing.T) {
	r := newRig(t, wfotel.WithErrorText())
	fl := doFlow("otel-retry", tries(errors.New("boom")), workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
	if _, err := inline(r, context.Background(), fl, item{1}); err != nil {
		t.Fatal(err)
	}
	do := r.named("workflow.do charge")
	if len(do) != 2 {
		t.Fatalf("%d do spans", len(do))
	}
	failed, ok := do[0], do[1]
	if str(t, failed, wfotel.AttrCallTry) != "0" || str(t, failed, wfotel.AttrCallOutcome) != "error" {
		t.Errorf("first try %v", failed.Attributes())
	}
	if failed.Status().Code != codes.Error || failed.Status().Description != "boom" {
		t.Errorf("first try status %v", failed.Status())
	}
	if len(failed.Events()) != 1 || failed.Events()[0].Name != "exception" {
		t.Errorf("first try events %v", failed.Events())
	}
	if _, has := attr(failed, wfotel.AttrErrorCode); has {
		t.Errorf("an error with no code has %s", wfotel.AttrErrorCode)
	}
	if str(t, ok, wfotel.AttrCallTry) != "1" || str(t, ok, wfotel.AttrCallOutcome) != "ok" || ok.Status().Code != codes.Unset || len(ok.Events()) != 0 {
		t.Errorf("second try %v %v", ok.Attributes(), ok.Status())
	}
	if n := r.count(wfotel.MetricTryDuration, attribute.String(wfotel.AttrCallOutcome, "error")); n != 1 {
		t.Errorf("error samples %d", n)
	}
	if n := r.sum(wfotel.MetricCallRecords, attribute.String(wfotel.AttrCallStatus, "retry"), attribute.String(wfotel.AttrFlow, "otel-retry")); n != 1 {
		t.Errorf("retry records %d", n)
	}
	if n := r.count(wfotel.MetricCallDuration, attribute.String(wfotel.AttrCallStatus, "retry")); n != 0 {
		t.Errorf("a retry record was timed as a finished call: %d", n)
	}
	if n := r.count(wfotel.MetricCallDuration, attribute.String(wfotel.AttrCallStatus, "done"), attribute.String(wfotel.AttrCallKind, "do")); n != 1 {
		t.Errorf("done call durations %d", n)
	}
}

// A snoozed try is not an error, read from the core's mark, wrapped or not.
func TestSnoozeIsNotAnError(t *testing.T) {
	for name, snooze := range map[string]error{
		"plain":   workflow.Snooze(0),
		"wrapped": fmt.Errorf("later: %w", workflow.Snooze(0)),
	} {
		t.Run(name, func(t *testing.T) { snoozeCase(t, snooze) })
	}
}

func snoozeCase(t *testing.T, snooze error) {
	r := newRig(t)
	if _, err := inline(r, context.Background(), doFlow("otel-snooze", tries(snooze)), item{1}); err != nil {
		t.Fatal(err)
	}
	do := r.named("workflow.do charge")
	if len(do) != 2 {
		t.Fatalf("%d do spans", len(do))
	}
	if s := do[0]; str(t, s, wfotel.AttrCallOutcome) != "snooze" || s.Status().Code != codes.Unset || len(s.Events()) != 0 {
		t.Errorf("snoozed try %v %v %v", s.Attributes(), s.Status(), s.Events())
	}
	if _, has := attr(do[0], wfotel.AttrErrorCode); has {
		t.Errorf("a snooze has %s", wfotel.AttrErrorCode)
	}
	if n := r.count(wfotel.MetricTryDuration, attribute.String(wfotel.AttrCallOutcome, "snooze")); n != 1 {
		t.Errorf("snooze try samples %d", n)
	}
	if n := r.sum(wfotel.MetricCallRecords, attribute.String(wfotel.AttrCallStatus, "snooze")); n != 1 {
		t.Errorf("snooze records %d", n)
	}
}

// A snooze past the call's limit fails the call before the After runs, so the
// try is an error like any other, not a snooze.
func TestSnoozePastItsLimitIsAnError(t *testing.T) {
	r := newRig(t, wfotel.WithErrorText())
	fl := doFlow("otel-oversnooze", tries(workflow.Snooze(time.Hour)), workflow.Retry(workflow.RetryPolicy{Attempts: 3, Until: time.Minute}))
	if _, err := inline(r, context.Background(), fl, item{1}); err == nil {
		t.Fatal("the run did not fail")
	}
	do := r.named("workflow.do charge")
	if len(do) != 1 || str(t, do[0], wfotel.AttrCallOutcome) != "error" || do[0].Status().Code != codes.Error || !strings.Contains(do[0].Status().Description, "Until") {
		t.Fatalf("spans %v", r.ended())
	}
	if n := r.count(wfotel.MetricTryDuration, attribute.String(wfotel.AttrCallOutcome, "snooze")); n != 0 {
		t.Errorf("snooze try samples %d", n)
	}
	if n := r.sum(wfotel.MetricCallRecords, attribute.String(wfotel.AttrCallStatus, "failed")); n != 1 {
		t.Errorf("failed records %d", n)
	}
}

func TestPermanentFailure(t *testing.T) {
	r := newRig(t, wfotel.WithErrorText())
	_, err := inline(r, context.Background(), doFlow("otel-perm", tries(workflow.Permanent(errors.New("declined")))), item{1})
	if err == nil {
		t.Fatal("the run did not fail")
	}
	do := r.named("workflow.do charge")
	if len(do) != 1 || str(t, do[0], wfotel.AttrCallOutcome) != "permanent" || do[0].Status().Code != codes.Error {
		t.Fatalf("spans %v", r.ended())
	}
	if got := str(t, do[0], wfotel.AttrErrorCode); got != "permanent" {
		t.Errorf("try code %q", got)
	}
	run := r.named("workflow.flow otel-perm")
	if len(run) != 1 {
		t.Fatalf("run spans %v", r.ended())
	}
	if str(t, run[0], wfotel.AttrRunStatus) != "failed" || run[0].Status().Code != codes.Error || len(run[0].Events()) != 1 {
		t.Errorf("run span %v %v %v", run[0].Attributes(), run[0].Status(), run[0].Events())
	}
	if got := str(t, run[0], wfotel.AttrErrorCall); got != "charge#0" {
		t.Errorf("run span call %q", got)
	}
	if got := str(t, run[0], wfotel.AttrErrorCode); got != "permanent" {
		t.Errorf("run span code %q", got)
	}
	if n := r.sum(wfotel.MetricRunEnds, attribute.String(wfotel.AttrFlow, "otel-perm"), attribute.String(wfotel.AttrRunStatus, "failed")); n != 1 {
		t.Errorf("failed runs %d", n)
	}
	if n := r.count(wfotel.MetricCallDuration, attribute.String(wfotel.AttrCallStatus, "failed"), attribute.String(wfotel.AttrCallKind, "do")); n != 1 {
		t.Errorf("failed call durations %d", n)
	}
}

// Without the Observer no run span is open, so a try's span is a new root,
// never a child of the span its ctx holds (under the engine, the worker's).
func TestHooksAloneMakeRoots(t *testing.T) {
	r := newRig(t)
	ctx, caller := r.tp.Tracer("caller").Start(context.Background(), "caller")
	if _, err := workflow.RunInline(ctx, doFlow("otel-alone", tries()), item{1}, workflow.Hook(r.inst.Hooks())); err != nil {
		t.Fatal(err)
	}
	caller.End()
	do := r.named("workflow.do charge")
	if len(do) != 1 || do[0].Parent().IsValid() || do[0].SpanContext().TraceID() == caller.SpanContext().TraceID() {
		t.Fatalf("the Do's span is not a new root: %v", r.ended())
	}
	if len(r.named("workflow.flow otel-alone")) != 0 {
		t.Error("a run span without the Observer")
	}
}

// With the Observer the run's span is the parent, even when the ctx holds
// another span.
func TestRunSpanBeatsTheCtxSpan(t *testing.T) {
	r := newRig(t)
	ctx, caller := r.tp.Tracer("caller").Start(context.Background(), "caller")
	if _, err := inline(r, ctx, doFlow("otel-parent", tries()), item{1}); err != nil {
		t.Fatal(err)
	}
	caller.End()
	do, run := r.named("workflow.do charge"), r.named("workflow.flow otel-parent")
	if len(do) != 1 || len(run) != 1 || !childOf(do[0], run[0]) {
		t.Fatalf("the Do's span is not the run span's child: %v", r.ended())
	}
}

func TestSpanName(t *testing.T) {
	r := newRig(t,
		wfotel.WithSpanName(func(c workflow.CallInfo) string { return "custom." + string(c.Kind) }),
		wfotel.WithRunSpanName(func(o workflow.Observed) string { return "custom.flow." + o.Flow }))
	if _, err := inline(r, context.Background(), doFlow("otel-name", tries()), item{1}); err != nil {
		t.Fatal(err)
	}
	if len(r.named("custom.do")) != 1 || len(r.named("custom.flow.otel-name")) != 1 {
		t.Fatalf("spans %v", r.ended())
	}
}

func TestDefaultSpanNames(t *testing.T) {
	for _, c := range []struct {
		info workflow.CallInfo
		want string
	}{
		{workflow.CallInfo{Kind: "do", Action: "charge", Key: "pay#3"}, "workflow.do charge"},
		{workflow.CallInfo{Kind: "run", Key: "price-for-order-81#12"}, "workflow.run"},
	} {
		if got := wfotel.SpanName(c.info); got != c.want {
			t.Errorf("SpanName(%+v) = %q, want %q", c.info, got, c.want)
		}
	}
	if got := wfotel.RunSpanName(workflow.Observed{Run: "r_00000000000000000000000000000001", Flow: "billing"}); got != "workflow.flow billing" {
		t.Errorf("RunSpanName = %q", got)
	}
}

// A run that parks has one span per pass: the first ends waiting, with no
// error; a call of the second pass is that pass's child.
func TestRunSpanPerPass(t *testing.T) {
	r := newRig(t)
	fl := workflow.Define("otel-park", func(ctx workflow.Ctx, in item) (item, error) {
		if err := workflow.Sleep(ctx, "nap", 20*time.Millisecond); err != nil {
			return item{}, err
		}
		return workflow.Run(ctx, "price", func(context.Context) (item, error) { return item{N: 7}, nil })
	})
	out, err := onEngine(r, fl, item{1})
	if err != nil || out.N != 7 {
		t.Fatalf("%v %v", out, err)
	}
	passes := r.named("workflow.flow otel-park")
	if len(passes) != 2 {
		t.Fatalf("%d run spans: %v", len(passes), r.ended())
	}
	first, second := passes[0], passes[1]
	for _, p := range passes {
		if _, has := attr(p, wfotel.AttrRunLost); has || str(t, p, wfotel.AttrRunLeft) != "settled" {
			t.Errorf("a pass not ended on its end notice: %v", p.Attributes())
		}
	}
	if !first.EndTime().Before(second.StartTime()) {
		t.Error("the first pass ended only when the second started")
	}
	if str(t, first, wfotel.AttrRunStatus) != "waiting" || first.Status().Code != codes.Unset || len(first.Events()) != 0 {
		t.Errorf("parked pass %v %v", first.Attributes(), first.Status())
	}
	if str(t, second, wfotel.AttrRunStatus) != "done" || str(t, first, wfotel.AttrRun) != str(t, second, wfotel.AttrRun) {
		t.Errorf("second pass %v", second.Attributes())
	}
	run := r.named("workflow.run")
	if len(run) != 1 || str(t, run[0], wfotel.AttrCallOutcome) != "ok" || !childOf(run[0], second) {
		t.Errorf("run call spans %v", r.ended())
	}
}

func TestFailedRunSpan(t *testing.T) {
	r := newRig(t, wfotel.WithErrorText())
	fl := workflow.Define("otel-panic", func(ctx workflow.Ctx, in item) (item, error) { panic("kaboom") })
	if _, err := onEngine(r, fl, item{1}); err == nil || !strings.Contains(err.Error(), "kaboom") {
		t.Fatalf("the run did not fail with the panic: %v", err)
	}
	run := r.named("workflow.flow otel-panic")
	if len(run) != 1 || str(t, run[0], wfotel.AttrRunStatus) != "failed" || run[0].Status().Code != codes.Error {
		t.Fatalf("spans %v", r.ended())
	}
	if !strings.Contains(run[0].Status().Description, "kaboom") {
		t.Errorf("status %v", run[0].Status())
	}
	if _, has := attr(run[0], wfotel.AttrErrorCall); has {
		t.Error("a body's panic names a failed call")
	}
	if n := r.sum(wfotel.MetricRunEnds, attribute.String(wfotel.AttrRunStatus, "failed")); n != 1 {
		t.Errorf("failed runs %d", n)
	}
}

// A cancelled run's span says cancelled and is not an error.
func TestCancelledRunSpan(t *testing.T) {
	r := newRig(t)
	obs := r.inst.Observer()
	obs(workflow.Observed{Run: "r_c", Pass: "p_c", Flow: "direct", Status: workflow.StatusRunning})
	obs(workflow.Observed{Run: "r_c", Pass: "p_c", Flow: "direct", Left: journal.PassSettled, Status: workflow.StatusCancelled, Err: workflow.ErrCancelled, Code: "cancelled"})
	run := r.named("workflow.flow direct")
	if len(run) != 1 || str(t, run[0], wfotel.AttrRunStatus) != "cancelled" || run[0].Status().Code != codes.Unset || len(run[0].Events()) != 0 {
		t.Fatalf("spans %v", r.ended())
	}
}

var t0 = time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)

// lost reports whether a span ended as a lost pass, with no status, at want.
func lost(t *testing.T, s sdktrace.ReadOnlySpan, want time.Time) {
	t.Helper()
	if str(t, s, wfotel.AttrRunLost) != "true" {
		t.Errorf("span %q not marked lost: %v", s.Name(), s.Attributes())
	}
	if _, has := attr(s, wfotel.AttrRunStatus); has {
		t.Errorf("a lost pass has a status: %v", s.Attributes())
	}
	if !s.EndTime().Equal(want) {
		t.Errorf("ended at %v, want its last activity %v", s.EndTime(), want)
	}
}

// The run's next pass does not end a pass whose end was not shown: the two may
// overlap. The lost one ends at Shutdown, at its last activity; an end of a
// pass with no open span makes no span.
func TestNextPassLeavesALostOneOpen(t *testing.T) {
	clk := clock.NewFake(t0)
	r := newRig(t, wfotel.WithClock(clk))
	obs := r.inst.Observer()
	obs(workflow.Observed{Run: "r_x", Pass: "p_lost", Flow: "direct", Status: workflow.StatusRunning})
	clk.Advance(time.Hour)
	obs(workflow.Observed{Run: "r_x", Pass: "p_next", Flow: "direct", Status: workflow.StatusRunning})
	if n := len(r.ended()); n != 0 {
		t.Fatalf("%d spans ended early", n)
	}
	obs(workflow.Observed{Run: "r_x", Pass: "p_next", Flow: "direct", Left: journal.PassSettled, Status: workflow.StatusDone})
	obs(workflow.Observed{Run: "r_x", Pass: "p_next", Flow: "direct", Left: journal.PassSettled, Status: workflow.StatusDone})
	obs(workflow.Observed{Run: "r_y", Pass: "p_y", Flow: "direct", Left: journal.PassSettled, Status: workflow.StatusQueued})
	ended := r.named("workflow.flow direct")
	if len(ended) != 1 {
		t.Fatalf("%d run spans, want 1", len(ended))
	}
	if _, has := attr(ended[0], wfotel.AttrRunLost); has || !ended[0].EndTime().Equal(t0.Add(time.Hour)) {
		t.Errorf("a shown end %v at %v", ended[0].Attributes(), ended[0].EndTime())
	}
	if err := r.inst.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ended = r.named("workflow.flow direct"); len(ended) != 2 {
		t.Fatalf("%d run spans after Shutdown, want 2", len(ended))
	}
	lost(t, ended[1], t0)
	if !ended[1].StartTime().Equal(t0) {
		t.Errorf("started at %v, not by the clock", ended[1].StartTime())
	}
}

// A try's start and end move its pass's last activity, so a lost pass ends
// at its last try's end.
func TestLastActivityFromTries(t *testing.T) {
	clk := clock.NewFake(t0)
	r := newRig(t, wfotel.WithClock(clk))
	obs, hooks := r.inst.Observer(), r.inst.Hooks()
	obs(workflow.Observed{Run: "r_a", Pass: "p_a", Flow: "direct", Status: workflow.StatusRunning})
	clk.Advance(time.Minute)
	info := workflow.CallInfo{Run: "r_a", Pass: "p_a", Key: "charge#0", Kind: "do", Action: "charge"}
	ctx := hooks.Before(context.Background(), info)
	clk.Advance(time.Minute)
	hooks.After(ctx, info, workflow.CallResult{})
	clk.Advance(time.Hour)
	if err := r.inst.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	run, do := r.named("workflow.flow direct"), r.named("workflow.do charge")
	if len(run) != 1 || len(do) != 1 {
		t.Fatalf("spans %v", r.ended())
	}
	lost(t, run[0], t0.Add(2*time.Minute))
	if !do[0].StartTime().Equal(t0.Add(time.Minute)) || !do[0].EndTime().Equal(t0.Add(2*time.Minute)) || !childOf(do[0], run[0]) {
		t.Errorf("try span %v to %v", do[0].StartTime(), do[0].EndTime())
	}
}

// Shutdown ends every open pass as lost; the Instrumentation goes on working
// after it, and a pass it ended is not ended again.
func TestShutdownEndsOpenPasses(t *testing.T) {
	clk := clock.NewFake(t0)
	r := newRig(t, wfotel.WithClock(clk))
	obs := r.inst.Observer()
	obs(workflow.Observed{Run: "r_1", Pass: "p_1", Flow: "direct", Status: workflow.StatusRunning})
	clk.Advance(time.Second)
	obs(workflow.Observed{Run: "r_2", Pass: "p_2", Flow: "direct", Status: workflow.StatusRunning})
	clk.Advance(time.Hour)
	if err := r.inst.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	ended := r.named("workflow.flow direct")
	if len(ended) != 2 {
		t.Fatalf("%d spans ended, want 2", len(ended))
	}
	lost(t, ended[0], t0)
	lost(t, ended[1], t0.Add(time.Second))
	obs(workflow.Observed{Run: "r_1", Pass: "p_1", Flow: "direct", Left: journal.PassSettled, Status: workflow.StatusDone})
	obs(workflow.Observed{Run: "r_3", Pass: "p_3", Flow: "direct", Status: workflow.StatusRunning})
	obs(workflow.Observed{Run: "r_3", Pass: "p_3", Flow: "direct", Left: journal.PassSettled, Status: workflow.StatusDone})
	if ended = r.named("workflow.flow direct"); len(ended) != 3 || str(t, ended[2], wfotel.AttrRun) != "r_3" {
		t.Errorf("after Shutdown: %v", r.ended())
	}
}

// Past 10,000 open passes the oldest is ended, so lost passes never grow the
// table without bound, whichever run it is of.
func TestOpenRunsAreBounded(t *testing.T) {
	clk := clock.NewFake(t0)
	r := newRig(t, wfotel.WithClock(clk))
	obs := r.inst.Observer()
	const max = 10_000
	id := func(n int) workflow.RunID { return workflow.RunID(fmt.Sprintf("r_%05d", n)) }
	start := func(run workflow.RunID, pass string) {
		obs(workflow.Observed{Run: run, Pass: pass, Flow: "bounded", Status: workflow.StatusRunning})
	}
	for n := range max {
		start(id(n), fmt.Sprintf("p_%05d", n))
	}
	if n := len(r.ended()); n != 0 {
		t.Fatalf("%d spans ended before the table was full", n)
	}
	clk.Advance(time.Minute)
	start(id(0), "p_second") // r_00000's second pass: the oldest, its first, goes
	start(id(max), "p_last")
	ended := r.named("workflow.flow bounded")
	if len(ended) != 2 {
		t.Fatalf("%d spans ended, want the two oldest", len(ended))
	}
	for n, s := range ended {
		if got := str(t, s, wfotel.AttrRun); got != string(id(n)) {
			t.Errorf("evicted %q, not the oldest", got)
		}
		lost(t, s, t0)
	}
}

// A panic's saved text holds its stack: the status keeps its first line, the
// exception event the whole text.
func TestPanicStatusFirstLine(t *testing.T) {
	r := newRig(t, wfotel.WithErrorText())
	fl := doFlow("otel-dopanic", func(context.Context, item) (item, error) { panic("kaboom") })
	if _, err := inline(r, context.Background(), fl, item{1}); err == nil {
		t.Fatal("the run did not fail")
	}
	do, run := r.named("workflow.do charge"), r.named("workflow.flow otel-dopanic")
	if len(do) == 0 || len(run) != 1 {
		t.Fatalf("spans %v", r.ended())
	}
	for _, s := range []sdktrace.ReadOnlySpan{do[0], run[0]} {
		d := s.Status().Description
		if s.Status().Code != codes.Error || !strings.Contains(d, "kaboom") || strings.Contains(d, "\n") {
			t.Errorf("%s status %q", s.Name(), d)
		}
		msg := ""
		for _, e := range s.Events() {
			for _, kv := range e.Attributes {
				if kv.Key == "exception.message" {
					msg = kv.Value.Emit()
				}
			}
		}
		if !strings.Contains(msg, "\n") || !strings.HasPrefix(msg, d) {
			t.Errorf("%s exception message %q", s.Name(), msg)
		}
	}
}

// Each generation of a run is its own pass span, found by the run id and
// told apart by the generation.
func TestGenerationsOfOneRun(t *testing.T) {
	r := newRig(t)
	var fl workflow.Flow[item, item]
	fl = workflow.Define("otel-gens", func(ctx workflow.Ctx, in item) (item, error) {
		out, err := workflow.Do(ctx, "charge", act{"charge", tries()}, in)
		if err != nil || in.N > 1 {
			return out, err
		}
		return item{}, fl.ContinueAsNew(ctx, item{N: 2})
	})
	if _, err := inline(r, context.Background(), fl, item{1}); err != nil {
		t.Fatal(err)
	}
	runs, do := r.named("workflow.flow otel-gens"), r.named("workflow.do charge")
	if len(runs) != 2 || len(do) != 2 {
		t.Fatalf("spans %v", r.ended())
	}
	id := str(t, runs[0], wfotel.AttrRun)
	if !strings.HasPrefix(id, "r_") || str(t, runs[1], wfotel.AttrRun) != id {
		t.Errorf("run ids %q and %q", id, str(t, runs[1], wfotel.AttrRun))
	}
	for g, s := range runs {
		if got := str(t, s, wfotel.AttrRunGeneration); got != fmt.Sprint(g+1) {
			t.Errorf("pass %d generation %q", g, got)
		}
		if !childOf(do[g], s) {
			t.Errorf("generation %d's Do is not its pass's child", g+1)
		}
		if s.SpanContext().TraceID() == runs[1-g].SpanContext().TraceID() {
			t.Error("two passes share a trace")
		}
	}
	// RunInline shows continued during the first pass; the pass's end notice
	// then names the status the store holds
	ev := runs[0].Events()
	if len(ev) != 1 || ev[0].Name != wfotel.EventRunStatus || len(ev[0].Attributes) != 1 || ev[0].Attributes[0].Value.Emit() != "continued" {
		t.Errorf("first generation events %v", ev)
	}
	if str(t, runs[0], wfotel.AttrRunLeft) != "settled" {
		t.Errorf("first generation ended %v", runs[0].Attributes())
	}
}

// A pass that leaves without settling ends on its end notice, on time, with
// how it left, no status and no lost mark.
func TestPassLeftUnsettled(t *testing.T) {
	clk := clock.NewFake(t0)
	r := newRig(t, wfotel.WithClock(clk))
	obs := r.inst.Observer()
	for _, left := range []journal.PassLeft{journal.PassGaveBack, journal.PassStopped, journal.PassLeaseLost, journal.PassSettleFailed} {
		run := workflow.RunID("r_" + strings.ReplaceAll(string(left), " ", "_"))
		obs(workflow.Observed{Run: run, Pass: "p_" + string(run), Flow: "left", Status: workflow.StatusRunning})
		clk.Advance(time.Second)
		obs(workflow.Observed{Run: run, Pass: "p_" + string(run), Flow: "left", Left: left})
		ended := r.named("workflow.flow left")
		s := ended[len(ended)-1]
		if str(t, s, wfotel.AttrRun) != string(run) || str(t, s, wfotel.AttrRunLeft) != string(left) || !s.EndTime().Equal(clk.Now()) {
			t.Errorf("%s: %v ended %v", left, s.Attributes(), s.EndTime())
		}
		for _, k := range []string{wfotel.AttrRunStatus, wfotel.AttrRunLost} {
			if _, has := attr(s, k); has {
				t.Errorf("%s: span has %s", left, k)
			}
		}
	}
	if n := len(r.named("workflow.flow left")); n != 4 {
		t.Errorf("%d spans, want 4", n)
	}
	if n := r.sum(wfotel.MetricRunStatus, attribute.String(wfotel.AttrFlow, "left")); n != 4 {
		t.Errorf("status changes %d, want the 4 running notices", n)
	}
}

// Every end a host shows is counted: a run cancelled by an operator has no
// pass and no span, and a run that fails, is resumed and fails again at the
// same attempt ended twice, in two spans.
func TestRunEndsAreCounted(t *testing.T) {
	r := newRig(t)
	obs := r.inst.Observer()
	notice := func(run workflow.RunID, pass string, s workflow.RunStatus, left journal.PassLeft) {
		obs(workflow.Observed{Run: run, Pass: pass, Flow: "ends", Generation: 1, Attempt: 1, Status: s, Left: left})
	}
	notice("r_c", "", workflow.StatusCancelled, "")
	flow := attribute.String(wfotel.AttrFlow, "ends")
	if n := r.sum(wfotel.MetricRunEnds, flow); n != 1 || len(r.ended()) != 0 {
		t.Errorf("an operator's cancel: %d run ends and %d spans, want 1 and none", n, len(r.ended()))
	}
	for _, pass := range []string{"p_1", "p_2"} {
		notice("r_f", pass, workflow.StatusRunning, "")
		notice("r_f", pass, workflow.StatusFailed, journal.PassSettled)
		notice("r_f", "", workflow.StatusQueued, "") // resumed
	}
	if n := r.sum(wfotel.MetricRunEnds, flow, attribute.String(wfotel.AttrRunStatus, "failed")); n != 2 {
		t.Errorf("failed runs %d, want 2", n)
	}
	if n := len(r.named("workflow.flow ends")); n != 2 {
		t.Errorf("%d spans, want 2", n)
	}
}

func BenchmarkRunStartFull(b *testing.B) {
	inst, err := wfotel.New()
	if err != nil {
		b.Fatal(err)
	}
	obs := inst.Observer()
	for n := range 10_000 {
		obs(workflow.Observed{Run: "r", Pass: fmt.Sprintf("p_%05d", n), Flow: "bench", Status: workflow.StatusRunning})
	}
	ids := make([]workflow.RunID, b.N)
	for n := range ids {
		ids[n] = workflow.RunID(fmt.Sprintf("r_b%d", n))
	}
	b.ResetTimer()
	for n := range b.N {
		obs(workflow.Observed{Run: ids[n], Pass: string(ids[n]), Flow: "bench", Status: workflow.StatusRunning})
	}
}

// An After whose Before was not this instrumentation's ends nothing, and two
// instrumentations on one host never end each other's spans.
func TestTwoInstrumentations(t *testing.T) {
	a, b := newRig(t), newRig(t)
	stray := a.inst.Hooks()
	stray.After(context.Background(), workflow.CallInfo{Run: "r_s", Kind: "do", Action: "x"}, workflow.CallResult{})
	if n := len(a.ended()); n != 0 {
		t.Fatalf("an After with no Before ended %d spans", n)
	}
	_, err := workflow.RunInline(context.Background(), doFlow("otel-two", tries()), item{1},
		workflow.Observe(a.inst.Observer()), workflow.Hook(a.inst.Hooks()),
		workflow.Observe(b.inst.Observer()), workflow.Hook(b.inst.Hooks()))
	if err != nil {
		t.Fatal(err)
	}
	for name, r := range map[string]*rig{"a": a, "b": b} {
		do, run := r.named("workflow.do charge"), r.named("workflow.flow otel-two")
		if len(do) != 1 || len(run) != 1 || !childOf(do[0], run[0]) {
			t.Errorf("%s: spans %v", name, r.ended())
		}
	}
}
