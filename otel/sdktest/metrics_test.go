package sdktest

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	wfotel "github.com/ubgo/workflow/otel"
	otelapi "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestEngineMetrics(t *testing.T) {
	r := newRig(t)
	fl := workflow.Define("otel-metrics", func(ctx workflow.Ctx, in item) (item, error) {
		if err := workflow.Sleep(ctx, "nap", 20*time.Millisecond); err != nil {
			return item{}, err
		}
		if err := workflow.Event(ctx, "note", "slept"); err != nil {
			return item{}, err
		}
		return workflow.Run(ctx, "price", func(context.Context) (item, error) { return item{N: 7}, nil })
	})
	if _, err := onEngine(r, fl, item{1}); err != nil {
		t.Fatal(err)
	}
	flow := attribute.String(wfotel.AttrFlow, "otel-metrics")
	status := func(s string) attribute.KeyValue { return attribute.String(wfotel.AttrRunStatus, s) }
	if n := r.sum(wfotel.MetricRunEnds, flow, status("done")); n != 1 {
		t.Errorf("done runs %d", n)
	}
	if n := r.sum(wfotel.MetricRunEnds, flow); n != 1 {
		t.Errorf("runs ended %d", n)
	}
	if n := r.sum(wfotel.MetricRunStatus, flow, status("running")); n < 2 {
		t.Errorf("running %d", n)
	}
	if n := r.sum(wfotel.MetricRunStatus, flow, status("waiting")); n != 1 {
		t.Errorf("waiting %d", n)
	}
	kind := func(k string) attribute.KeyValue { return attribute.String(wfotel.AttrCallKind, k) }
	done := attribute.String(wfotel.AttrCallStatus, "done")
	for _, k := range []string{"run", "sleep"} {
		if n := r.sum(wfotel.MetricCallRecords, flow, kind(k), done); n != 1 {
			t.Errorf("%s records %d", k, n)
		}
		if n := r.count(wfotel.MetricCallDuration, flow, kind(k), done); n != 1 {
			t.Errorf("%s durations %d", k, n)
		}
	}
	if n := r.sum(wfotel.MetricCallRecords, kind("event")); n != 0 {
		t.Errorf("event records %d", n)
	}
	if n := r.sum(wfotel.MetricCallRecords, flow); n != 2 {
		t.Errorf("records %d", n)
	}
	for _, m := range []string{wfotel.MetricTryDuration, wfotel.MetricCallRecords, wfotel.MetricCallDuration, wfotel.MetricRunStatus, wfotel.MetricRunEnds} {
		keys := r.keys(m)
		if len(keys) == 0 {
			t.Errorf("%s has no points", m)
		}
		for k := range keys {
			if k == wfotel.AttrRun || k == wfotel.AttrCallKey || k == wfotel.AttrCallTry || k == wfotel.AttrRunGeneration || k == wfotel.AttrRunAttempt || k == wfotel.AttrFlowVersion || k == wfotel.AttrErrorCall || k == wfotel.AttrErrorCode || strings.HasPrefix(k, wfotel.AttrLabelPrefix) {
				t.Errorf("%s has attribute %s", m, k)
			}
		}
	}
}

// Without providers nothing is recorded, and the globals are never read.
func TestNoGlobals(t *testing.T) {
	spans, reader := tracetest.NewSpanRecorder(), sdkmetric.NewManualReader()
	otelapi.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otelapi.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	inst, err := wfotel.New()
	if err != nil {
		t.Fatal(err)
	}
	fl := doFlow("otel-globals", tries())
	if _, err := workflow.RunInline(context.Background(), fl, item{1}, workflow.Observe(inst.Observer()), workflow.Hook(inst.Hooks())); err != nil {
		t.Fatal(err)
	}
	if n := len(spans.Ended()); n != 0 {
		t.Errorf("%d spans on the global provider", n)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		if len(sm.Metrics) > 0 {
			t.Errorf("metrics on the global provider: %v", sm.Scope.Name)
		}
	}
}

// Only a finished call with both times is timed, whatever a record carries.
func TestCallDurationOnlyForFinished(t *testing.T) {
	r := newRig(t)
	obs := r.inst.Observer()
	t0 := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	for _, rec := range []journal.Record{
		{Key: "a#0", Kind: journal.KindDo, Action: "a", Status: journal.StatusRetry, Started: t0, Ended: t0.Add(time.Second)},
		{Key: "b#0", Kind: journal.KindDo, Action: "b", Status: journal.StatusDone, Started: t0.Add(time.Second), Ended: t0},
		{Key: "c#0", Kind: journal.KindDo, Action: "c", Status: journal.StatusDone, Ended: t0},
		{Key: "d#0", Kind: journal.KindDo, Action: "d", Status: journal.StatusDone, Started: t0, Ended: t0.Add(1500 * time.Millisecond)},
	} {
		obs(workflow.Observed{Run: "r_1", Flow: "direct", Record: rec})
	}
	if n := r.sum(wfotel.MetricCallRecords, attribute.String(wfotel.AttrFlow, "direct")); n != 4 {
		t.Errorf("records %d", n)
	}
	data := r.metrics()[wfotel.MetricCallDuration].(metricdata.Histogram[float64])
	if len(data.DataPoints) != 1 {
		t.Fatalf("timed %d calls, want only d", len(data.DataPoints))
	}
	if p := data.DataPoints[0]; p.Sum != 1.5 || !has(p.Attributes, []attribute.KeyValue{attribute.String(wfotel.AttrCallAction, "d")}) {
		t.Errorf("point %+v", p)
	}
}

// The histograms are in seconds with bounds in seconds, and the counters
// have units.
func TestUnitsAndBuckets(t *testing.T) {
	r := newRig(t)
	if _, err := inline(r, context.Background(), doFlow("otel-units", tries()), item{1}); err != nil {
		t.Fatal(err)
	}
	var rm metricdata.ResourceMetrics
	if err := r.reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		wfotel.MetricTryDuration: "s", wfotel.MetricCallDuration: "s",
		wfotel.MetricCallRecords: "{record}", wfotel.MetricRunStatus: "{change}", wfotel.MetricRunEnds: "{run}",
	}
	seen := 0
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if u, ok := want[m.Name]; ok {
				seen++
				if m.Unit != u {
					t.Errorf("%s unit %q, want %q", m.Name, m.Unit, u)
				}
			}
			h, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				continue
			}
			for _, p := range h.DataPoints {
				if !slices.Equal(p.Bounds, wfotel.DurationBuckets()) {
					t.Errorf("%s bounds %v", m.Name, p.Bounds)
				}
			}
		}
	}
	if seen != len(want) {
		t.Errorf("saw %d of %d metrics", seen, len(want))
	}
}

// A Wait's or a Select's action is a signal name the author chose, maybe
// built from data: it never becomes a metric attribute. A Do's action and a
// child's flow still do.
func TestWaitActionNotOnMetrics(t *testing.T) {
	r := newRig(t)
	obs := r.inst.Observer()
	t0 := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	for _, rec := range []journal.Record{
		{Key: "w#0", Kind: journal.KindWait, Action: "order-42-paid", Status: journal.StatusDone, Started: t0, Ended: t0.Add(time.Second)},
		{Key: "s#0", Kind: journal.KindSelect, Action: "order-43-paid", Status: journal.StatusDone, Started: t0, Ended: t0.Add(time.Second)},
		{Key: "d#0", Kind: journal.KindDo, Action: "charge", Status: journal.StatusDone, Started: t0, Ended: t0.Add(time.Second)},
		{Key: "c#0", Kind: journal.KindSpawn, Action: "child each counts", Status: journal.StatusDone, Started: t0, Ended: t0.Add(time.Second)},
	} {
		obs(workflow.Observed{Run: "r_1", Flow: "waits", Record: rec})
	}
	want := map[string]string{"wait": "", "select": "", "do": "charge", "spawn": "child"}
	for _, name := range []string{wfotel.MetricCallRecords, wfotel.MetricCallDuration} {
		seen := map[string]string{}
		var sets []attribute.Set
		switch d := r.metrics()[name].(type) {
		case metricdata.Sum[int64]:
			for _, p := range d.DataPoints {
				sets = append(sets, p.Attributes)
			}
		case metricdata.Histogram[float64]:
			for _, p := range d.DataPoints {
				sets = append(sets, p.Attributes)
			}
		default:
			t.Fatalf("%s: %T", name, d)
		}
		for _, set := range sets {
			kind, _ := set.Value(wfotel.AttrCallKind)
			action, _ := set.Value(wfotel.AttrCallAction)
			seen[kind.AsString()] = action.AsString()
		}
		if len(seen) != len(want) {
			t.Fatalf("%s: kinds %v", name, seen)
		}
		for k, a := range want {
			if seen[k] != a {
				t.Errorf("%s: %s action %q, want %q", name, k, seen[k], a)
			}
		}
	}
}
