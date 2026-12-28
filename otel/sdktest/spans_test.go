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
	r := newRig(t)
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

func TestSnoozeRecords(t *testing.T) {
	r := newRig(t)
	if _, err := inline(r, context.Background(), doFlow("otel-snooze", tries(workflow.Snooze(0))), item{1}); err != nil {
		t.Fatal(err)
	}
	if do := r.named("workflow.do charge"); len(do) != 2 {
		t.Fatalf("%d do spans", len(do))
	}
	if n := r.sum(wfotel.MetricCallRecords, attribute.String(wfotel.AttrCallStatus, "snooze")); n != 1 {
		t.Errorf("snooze records %d", n)
	}
}

func TestPermanentFailure(t *testing.T) {
	r := newRig(t)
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

// Without the Observer no run span is open, so a try's span is a child of
// the span its ctx holds: under RunInline, the caller's.
func TestHooksAloneUseTheCtxSpan(t *testing.T) {
	r := newRig(t)
	ctx, caller := r.tp.Tracer("caller").Start(context.Background(), "caller")
	if _, err := workflow.RunInline(ctx, doFlow("otel-alone", tries()), item{1}, workflow.Hook(r.inst.Hooks())); err != nil {
		t.Fatal(err)
	}
	caller.End()
	do := r.named("workflow.do charge")
	if len(do) != 1 || do[0].Parent().SpanID() != caller.SpanContext().SpanID() {
		t.Fatalf("the Do's span is not the caller's child: %v", r.ended())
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
	r := newRig(t)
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
	obs(workflow.Observed{Run: "r_c", Flow: "direct", Status: workflow.StatusRunning})
	obs(workflow.Observed{Run: "r_c", Flow: "direct", Status: workflow.StatusCancelled, Err: workflow.ErrCancelled, Code: "cancelled"})
	run := r.named("workflow.flow direct")
	if len(run) != 1 || str(t, run[0], wfotel.AttrRunStatus) != "cancelled" || run[0].Status().Code != codes.Unset || len(run[0].Events()) != 0 {
		t.Fatalf("spans %v", r.ended())
	}
}

// A pass whose end was never shown ends when the run's next pass starts, with
// no status; an end with no open pass makes no span.
func TestLostPassEndsAtTheNext(t *testing.T) {
	r := newRig(t)
	obs := r.inst.Observer()
	obs(workflow.Observed{Run: "r_x", Flow: "direct", Status: workflow.StatusRunning})
	if n := len(r.ended()); n != 0 {
		t.Fatalf("%d spans ended early", n)
	}
	obs(workflow.Observed{Run: "r_x", Flow: "direct", Status: workflow.StatusRunning})
	ended := r.named("workflow.flow direct")
	if len(ended) != 1 {
		t.Fatalf("spans %v", r.ended())
	}
	if _, has := attr(ended[0], wfotel.AttrRunStatus); has {
		t.Errorf("a lost pass has a status: %v", ended[0].Attributes())
	}
	obs(workflow.Observed{Run: "r_x", Flow: "direct", Status: workflow.StatusDone})
	obs(workflow.Observed{Run: "r_x", Flow: "direct", Status: workflow.StatusDone})
	obs(workflow.Observed{Run: "r_y", Flow: "direct", Status: workflow.StatusQueued})
	if n := len(r.named("workflow.flow direct")); n != 2 {
		t.Errorf("%d run spans, want 2", n)
	}
}

// Past 10,000 open passes the oldest is ended, so lost passes never grow the
// table without bound.
func TestOpenRunsAreBounded(t *testing.T) {
	r := newRig(t)
	obs := r.inst.Observer()
	const max = 10_000
	for n := range max + 1 {
		obs(workflow.Observed{Run: workflow.RunID(fmt.Sprintf("r_%05d", n)), Flow: "bounded", Status: workflow.StatusRunning})
	}
	ended := r.named("workflow.flow bounded")
	if len(ended) != 1 {
		t.Fatalf("%d spans ended, want the oldest", len(ended))
	}
	if got := str(t, ended[0], wfotel.AttrRun); got != "r_00000" {
		t.Errorf("ended %q, not the oldest", got)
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
