package sdktest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	wfotel "github.com/ubgo/workflow/otel"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// An instrumentation that makes no spans leaves the ctx's span alone: the
// app's own, or that of a tracing instrumentation on the same host.
func TestNoTracerLeavesTheAppsSpan(t *testing.T) {
	metricsOnly := func(t *testing.T, opts ...wfotel.Option) *wfotel.Instrumentation {
		t.Helper()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader()))
		inst, err := wfotel.New(append(opts, wfotel.WithMeterProvider(mp))...)
		if err != nil {
			t.Fatal(err)
		}
		return inst
	}
	for name, opts := range map[string][]wfotel.Option{
		"no provider":    nil,
		"no-op provider": {wfotel.WithTracerProvider(noop.NewTracerProvider())},
	} {
		for _, c := range []struct {
			name             string
			observe, tracing bool
		}{{"hooks only", false, false}, {"hooks and observer", true, false}, {"after a tracing one", true, true}} {
			t.Run(name+", "+c.name, func(t *testing.T) {
				r := newRig(t)
				inst := metricsOnly(t, opts...)
				var run []workflow.InlineOption
				if c.tracing {
					run = append(run, workflow.Observe(r.inst.Observer()), workflow.Hook(r.inst.Hooks()))
				}
				if c.observe {
					run = append(run, workflow.Observe(inst.Observer()))
				}
				run = append(run, workflow.Hook(inst.Hooks()))
				ctx, app := r.tp.Tracer("app").Start(context.Background(), "app")
				var seen trace.Span
				fl := doFlow("otel-app", func(ctx context.Context, in item) (item, error) {
					seen = trace.SpanFromContext(ctx)
					if !seen.IsRecording() {
						t.Error("the action's ctx holds a span that records nothing")
					}
					return in, nil
				})
				if _, err := workflow.RunInline(ctx, fl, item{1}, run...); err != nil {
					t.Fatal(err)
				}
				app.End()
				want := app.SpanContext()
				if c.tracing {
					do := r.named("workflow.do charge")
					if len(do) != 1 {
						t.Fatalf("spans %v", r.ended())
					}
					want = do[0].SpanContext()
				}
				if !seen.SpanContext().Equal(want) {
					t.Errorf("the action ran under span %v, want %v", seen.SpanContext().SpanID(), want.SpanID())
				}
			})
		}
	}
}

// badProcessor panics in OnStart or OnEnd.
type badProcessor struct {
	sdktrace.SpanProcessor
	start, end bool
}

func (b badProcessor) OnStart(context.Context, sdktrace.ReadWriteSpan) {
	if b.start {
		panic("on start")
	}
}

func (b badProcessor) OnEnd(sdktrace.ReadOnlySpan) {
	if b.end {
		panic("on end")
	}
}

// badClock panics when read.
type badClock struct{ clock.Real }

func (badClock) Now() time.Time { panic("no time") }

// A panic in anything the app supplied never reaches the engine, which would
// give the run back on every running notice: the run finishes, and a span
// whose name function panicked has its default name.
func TestAppPanicsNeverStopARun(t *testing.T) {
	bad := func(p badProcessor) wfotel.Option {
		return wfotel.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(p)))
	}
	for name, c := range map[string]struct {
		opt   wfotel.Option
		spans bool // the run's and the try's span are still made
	}{
		"run span name": {wfotel.WithRunSpanName(func(workflow.Observed) string { panic("name") }), true},
		"try span name": {wfotel.WithSpanName(func(workflow.CallInfo) string { panic("name") }), true},
		"clock":         {wfotel.WithClock(badClock{}), true},
		"span starts":   {bad(badProcessor{start: true}), false},
		"span ends":     {bad(badProcessor{end: true}), false},
		"missing label": {wfotel.WithSpanName(func(c workflow.CallInfo) string { return c.Labels["x"][5:] }), true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, c.opt)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			eng := engine.New(memory.New(), engine.Poll(5*time.Millisecond), engine.Observe(r.inst.Observer()), engine.Hook(r.inst.Hooks()))
			fl := doFlow("otel-bad", tries())
			startWorker(t, ctx, eng, 1, fl)
			h, err := fl.Start(ctx, eng, item{1})
			if err != nil {
				t.Fatal(err)
			}
			if out, err := h.Result(ctx); err != nil || out.N != 2 {
				t.Fatalf("the run did not finish: %v %v", out, err)
			}
			if err := eng.Idle(ctx); err != nil {
				t.Fatal(err)
			}
			if err := r.inst.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			if n := r.sum(wfotel.MetricRunEnds); n != 1 {
				t.Errorf("run ends %d, want 1", n)
			}
			if n := r.count(wfotel.MetricTryDuration); n != 1 {
				t.Errorf("tries %d, want 1", n)
			}
			if !c.spans {
				return
			}
			run, do := r.named("workflow.flow otel-bad"), r.named("workflow.do charge")
			if len(run) != 1 || len(do) != 1 || !childOf(do[0], run[0]) || run[0].Status().Code == codes.Error {
				t.Errorf("spans %v", r.ended())
			}
		})
	}
}

// startWorker runs a worker for defs until the test ends.
func startWorker(t *testing.T, ctx context.Context, eng *engine.Engine, slots int, defs ...workflow.Definition) *engine.Worker {
	t.Helper()
	w := eng.Worker(engine.Slots(slots))
	if err := w.Register(defs...); err != nil {
		t.Fatal(err)
	}
	wctx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Start(wctx) }()
	t.Cleanup(func() { stop(); <-done })
	return w
}
