package sdktest

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	wfotel "github.com/ubgo/workflow/otel"
	"go.opentelemetry.io/otel/attribute"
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
func ask(eng *engine.Engine) func(context.Context) ([]wfotel.UnservedRuns, error) {
	return func(ctx context.Context) ([]wfotel.UnservedRuns, error) {
		vs, err := eng.Unserved(ctx, 5*time.Minute)
		var out []wfotel.UnservedRuns
		for _, v := range vs {
			out = append(out, wfotel.UnservedRuns{Flow: v.Flow, Version: v.Pin, Runs: v.Runs - v.Failed - v.Changed})
		}
		return out, err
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

// A question that fails or panics is an error of the collection and gives no
// number, the next one is asked again, and Unregister ends the asking.
func TestUnservedQuestionFails(t *testing.T) {
	r := newRig(t)
	asked, answer := 0, func() ([]wfotel.UnservedRuns, error) { return nil, errors.New("the store is away") }
	reg, err := r.inst.WatchUnserved(func(context.Context) ([]wfotel.UnservedRuns, error) { asked++; return answer() })
	if err != nil {
		t.Fatal(err)
	}
	if got, err := r.unservedNow(); err == nil || !strings.Contains(err.Error(), "workflow.runs.unserved: the store is away") || len(got) != 0 {
		t.Fatalf("a failed question: %v %v", got, err)
	}
	answer = func() ([]wfotel.UnservedRuns, error) { panic("a bug of the app") }
	if got, err := r.unservedNow(); err == nil || !strings.Contains(err.Error(), "panicked") || len(got) != 0 {
		t.Fatalf("a panic: %v %v", got, err)
	}
	one := wfotel.UnservedRuns{Flow: "order", Version: 1, Runs: 4}
	answer = func() ([]wfotel.UnservedRuns, error) { return []wfotel.UnservedRuns{one}, nil }
	if got, err := r.unservedNow(); err != nil || !got[one] {
		t.Fatalf("the next question: %v %v", got, err)
	}
	if err := reg.Unregister(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.unservedNow(); err != nil || asked != 3 {
		t.Fatalf("asked %d times, want 3: not after Unregister (%v)", asked, err)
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
	reg, err := inst.WatchUnserved(func(context.Context) ([]wfotel.UnservedRuns, error) {
		t.Error("asked without a meter provider")
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Unregister(); err != nil {
		t.Fatal(err)
	}
}
