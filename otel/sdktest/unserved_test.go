package sdktest

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	wfotel "github.com/ubgo/workflow/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// unservedNow collects the gauge: the runs by flow and version, and the error
// the collection ended with.
func (r *rig) unservedNow() (map[wfotel.UnservedRuns]bool, error) {
	r.t.Helper()
	var rm metricdata.ResourceMetrics
	err := r.reader.Collect(context.Background(), &rm)
	out := map[wfotel.UnservedRuns]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "workflow.runs.unserved" {
				continue
			}
			g, ok := m.Data.(metricdata.Gauge[int64])
			if !ok || m.Unit != "{run}" {
				r.t.Fatalf("%s is a %T in %q, want a gauge in {run}", m.Name, m.Data, m.Unit)
			}
			for _, p := range g.DataPoints {
				flow, _ := p.Attributes.Value(attribute.Key("workflow.flow"))
				version, _ := p.Attributes.Value(attribute.Key("workflow.flow.version"))
				if p.Attributes.Len() != 2 {
					r.t.Fatalf("attributes %v, want the flow and the version only", p.Attributes.ToSlice())
				}
				out[wfotel.UnservedRuns{Flow: flow.AsString(), Version: int(version.AsInt64()), Runs: int(p.Value)}] = true
			}
		}
	}
	return out, err
}

// ask answers WatchUnserved from an engine, as an app does.
func ask(eng *engine.Engine) func(context.Context) []wfotel.UnservedRuns {
	return func(ctx context.Context) []wfotel.UnservedRuns {
		vs, _ := eng.Unserved(ctx, 5*time.Minute)
		var out []wfotel.UnservedRuns
		for _, v := range vs {
			out = append(out, wfotel.UnservedRuns{Flow: v.Flow, Version: v.Pin, Runs: v.Runs - v.Failed - v.Changed})
		}
		return out
	}
}

// Runs that wait longer than allowed for a worker with their version are on
// the gauge, by flow and version, and their line ends when one serves them.
func TestUnservedRunsOnTheEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(clk))
	web := engine.New(be, engine.Clock(clk), engine.Log(nil), engine.StartOnly())
	r := newRig(t)
	reg, err := r.inst.WatchUnserved(ask(web))
	if err != nil {
		t.Fatal(err)
	}
	fl := workflow.Define("otel-unserved", func(_ workflow.Ctx, in item) (item, error) { return in, nil }, workflow.Version(3))
	for range 2 {
		if _, err := fl.Start(ctx, web, item{1}); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(when string, want map[wfotel.UnservedRuns]bool) {
		t.Helper()
		if got, err := r.unservedNow(); err != nil || !maps.Equal(got, want) {
			t.Fatalf("%s: %v %v, want %v", when, got, err, want)
		}
	}
	waiting := map[wfotel.UnservedRuns]bool{{Flow: "otel-unserved", Version: 3, Runs: 2}: true}
	expect("at once", nil)
	clk.Advance(6 * time.Minute)
	expect("after six minutes", waiting)

	eng := engine.New(be, engine.Clock(clk), engine.Log(nil))
	startWorker(t, ctx, eng, 1, fl)
	if err := eng.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	expect("with a worker", nil)

	if err := reg.Unregister(); err != nil {
		t.Fatal(err)
	}
}

// While list has no answer, panics or hangs until its ctx ends, the app's other
// metrics are still collected, with no error, after which a periodic reader
// would send nothing at all, and with time left to send them; and the next
// question is asked again.
func TestUnservedQuestionFails(t *testing.T) {
	one := wfotel.UnservedRuns{Flow: "order", Version: 1, Runs: 4}
	for name, list := range map[string]func(context.Context) []wfotel.UnservedRuns{
		"no answer": func(context.Context) []wfotel.UnservedRuns { return nil },
		"panics":    func(context.Context) []wfotel.UnservedRuns { panic("a bug of the app") },
		"hangs":     func(ctx context.Context) []wfotel.UnservedRuns { <-ctx.Done(); return nil },
	} {
		t.Run(name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			requests, err := mp.Meter("the app").Int64Counter("http.requests")
			if err != nil {
				t.Fatal(err)
			}
			requests.Add(context.Background(), 1)
			inst, err := wfotel.New(wfotel.WithMeterProvider(mp))
			if err != nil {
				t.Fatal(err)
			}
			answer := list
			if _, err := inst.WatchUnserved(func(ctx context.Context) []wfotel.UnservedRuns { return answer(ctx) }); err != nil {
				t.Fatal(err)
			}
			collected := func() map[string]bool {
				ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
				defer cancel()
				var rm metricdata.ResourceMetrics
				if err := errors.Join(reader.Collect(ctx, &rm), ctx.Err()); err != nil {
					t.Fatalf("the reader would send nothing: %v", err)
				}
				names := map[string]bool{}
				for _, s := range rm.ScopeMetrics {
					for _, m := range s.Metrics {
						names[m.Name] = true
					}
				}
				return names
			}
			if got := collected(); !got["http.requests"] || got["workflow.runs.unserved"] {
				t.Fatalf("collected %v, want the app's metric alone", got)
			}
			answer = func(context.Context) []wfotel.UnservedRuns { return []wfotel.UnservedRuns{one} }
			if got := collected(); !got["http.requests"] || !got["workflow.runs.unserved"] {
				t.Fatalf("the next question: collected %v", got)
			}
		})
	}
}

// A reader without a deadline still gives list one, Unregister ends the
// asking, and no function to ask is refused.
func TestUnservedAsksForATimeAndStops(t *testing.T) {
	r := newRig(t)
	asked := 0
	reg, err := r.inst.WatchUnserved(func(ctx context.Context) []wfotel.UnservedRuns {
		asked++
		if end, ok := ctx.Deadline(); !ok || time.Until(end) > 5*time.Second {
			t.Errorf("the question may take until %v", end)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.unservedNow(); err != nil {
		t.Fatal(err)
	}
	if err := reg.Unregister(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.unservedNow(); err != nil || asked != 1 {
		t.Fatalf("asked %d times, want once: not after Unregister (%v)", asked, err)
	}
	if _, err := r.inst.WatchUnserved(nil); err == nil {
		t.Fatal("no function to ask was accepted")
	}
}

// Without a meter provider nobody is asked, and watching is no error.
func TestUnservedWithoutAMeter(t *testing.T) {
	inst, err := wfotel.New()
	if err != nil {
		t.Fatal(err)
	}
	reg, err := inst.WatchUnserved(func(context.Context) []wfotel.UnservedRuns {
		t.Error("asked without a meter provider")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Unregister(); err != nil {
		t.Fatal(err)
	}
}
