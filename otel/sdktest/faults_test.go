package sdktest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	wfotel "github.com/ubgo/workflow/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// badMeter is a provider whose instruments panic when used.
type badMeter struct{ metricnoop.MeterProvider }
type badInstruments struct{ metricnoop.Meter }
type badCounter struct{ metricnoop.Int64Counter }
type badHistogram struct{ metricnoop.Float64Histogram }

func (badMeter) Meter(string, ...metric.MeterOption) metric.Meter { return badInstruments{} }
func (badInstruments) Int64Counter(string, ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return badCounter{}, nil
}
func (badInstruments) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return badHistogram{}, nil
}
func (badCounter) Add(context.Context, int64, ...metric.AddOption)           { panic("add") }
func (badHistogram) Record(context.Context, float64, ...metric.RecordOption) { panic("record") }

// A meter that panics on every use costs its counts, never a run or a span.
func TestPanickingMeter(t *testing.T) {
	r := newRig(t, wfotel.WithMeterProvider(badMeter{}))
	obs := r.inst.Observer()
	obs(workflow.Observed{Run: "r", Pass: "p", Flow: "direct", Record: journal.Record{Key: "a#0", Kind: journal.KindDo, Status: journal.StatusDone}})
	obs(workflow.Observed{Run: "r", Flow: "direct", Status: workflow.StatusCancelled})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	eng := engine.New(memory.New(), engine.Poll(5*time.Millisecond), engine.Observe(obs), engine.Hook(r.inst.Hooks()))
	fl := doFlow("otel-badmeter", tries())
	startWorker(t, ctx, eng, 1, fl)
	run, err := fl.Start(ctx, eng, item{1})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := run.Result(ctx); err != nil || out.N != 2 {
		t.Fatalf("the run did not finish: %v %v", out, err)
	}
	if err := eng.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	if n := len(r.named("workflow.flow otel-badmeter")); n != 1 || len(r.named("workflow.do charge")) != 1 {
		t.Errorf("spans %v", r.ended())
	}
}

// Shutdown ends every open pass even when the provider panics at each end.
func TestShutdownPastAPanickingProvider(t *testing.T) {
	var ended int
	r := newRig(t, wfotel.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(countEnds{n: &ended}))))
	for _, p := range []string{"p_1", "p_2"} {
		r.inst.Observer()(workflow.Observed{Run: "r", Pass: p, Flow: "direct", Status: workflow.StatusRunning})
	}
	if err := r.inst.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ended != 2 {
		t.Errorf("%d spans ended, want 2", ended)
	}
}

// countEnds counts the ends it is told, and panics on each.
type countEnds struct {
	badProcessor
	n *int
}

func (c countEnds) OnEnd(sdktrace.ReadOnlySpan) { *c.n++; panic("on end") }

// unmade is a provider whose spans have no identity, as a no-op one's; it
// counts what is done to them.
type unmade struct {
	noop.TracerProvider
	used *int
}
type unmadeTracer struct {
	noop.Tracer
	used *int
}
type unmadeSpan struct {
	noop.Span
	used *int
}

func (u unmade) Tracer(string, ...trace.TracerOption) trace.Tracer { return unmadeTracer{used: u.used} }
func (u unmadeTracer) Start(ctx context.Context, _ string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	s := unmadeSpan{used: u.used}
	return trace.ContextWithSpan(ctx, s), s
}
func (s unmadeSpan) End(...trace.SpanEndOption)            { *s.used++ }
func (s unmadeSpan) SetAttributes(...attribute.KeyValue)   { *s.used++ }
func (s unmadeSpan) AddEvent(string, ...trace.EventOption) { *s.used++ }

// A run span the provider did not make is not kept: no pass is open for it.
func TestUnmadeRunSpanIsNotKept(t *testing.T) {
	used := 0
	r := newRig(t, wfotel.WithTracerProvider(unmade{used: &used}))
	obs := r.inst.Observer()
	obs(workflow.Observed{Run: "r", Pass: "p_1", Flow: "direct", Status: workflow.StatusRunning})
	obs(workflow.Observed{Run: "r", Pass: "p_1", Flow: "direct", Status: workflow.StatusDone, Left: journal.PassSettled})
	obs(workflow.Observed{Run: "r", Pass: "p_2", Flow: "direct", Status: workflow.StatusRunning})
	if err := r.inst.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if used != 0 {
		t.Errorf("a span that was never made was used %d times", used)
	}
}

// The continued event is at the time of its notice, by the instrumentation's
// clock.
func TestContinuedEventTime(t *testing.T) {
	clk := clock.NewFake(t0)
	r := newRig(t, wfotel.WithClock(clk))
	o := workflow.Observed{Run: "r", Pass: "p", Flow: "direct", Status: workflow.StatusRunning}
	r.inst.Observer()(o)
	clk.Advance(time.Minute)
	o.Status = journal.RunContinued
	r.inst.Observer()(o)
	clk.Advance(time.Minute)
	o.Status, o.Left = workflow.StatusQueued, journal.PassSettled
	r.inst.Observer()(o)
	run := r.named("workflow.flow direct")
	if len(run) != 1 || len(run[0].Events()) != 1 {
		t.Fatalf("spans %v", r.ended())
	}
	if ev := run[0].Events()[0]; ev.Name != wfotel.EventRunStatus || !ev.Time.Equal(t0.Add(time.Minute)) {
		t.Errorf("event %s at %v, want %v", ev.Name, ev.Time, t0.Add(time.Minute))
	}
}

// noJSON is a result that never encodes.
type noJSON struct{ N int }

func (noJSON) MarshalJSON() ([]byte, error) { return nil, errors.New("no form") }

// The exception to interrupted that doc.go states: a result that does not
// encode is saved as failed though the pass was stopped, and a hook sees the
// same as for a try that is not saved.
func TestUnencodableResultWhileStopping(t *testing.T) {
	r := newRig(t)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	fl := workflow.Define("otel-noform", func(ctx workflow.Ctx, in item) (item, error) {
		_, err := workflow.Run(ctx, "make", func(context.Context) (noJSON, error) { stop(); return noJSON{}, nil })
		return in, err
	})
	if _, err := inline(r, ctx, fl, item{1}); err == nil {
		t.Fatal("the run finished")
	}
	s := r.named("workflow.run")
	if len(s) != 1 || str(t, s[0], wfotel.AttrCallOutcome) != "interrupted" {
		t.Fatalf("spans %v", r.ended())
	}
	if n := r.sum(wfotel.MetricCallRecords, attribute.String(wfotel.AttrCallStatus, "failed")); n != 1 {
		t.Errorf("failed records %d, want 1", n)
	}
}
