package sdktest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	wfotel "github.com/ubgo/workflow/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// rig is one instrumentation over an in-memory span recorder and metric
// reader.
type rig struct {
	t      *testing.T
	spans  *tracetest.SpanRecorder
	reader *sdkmetric.ManualReader
	tp     *sdktrace.TracerProvider
	inst   *wfotel.Instrumentation
}

func newRig(t *testing.T, opts ...wfotel.Option) *rig {
	t.Helper()
	r := &rig{t: t, spans: tracetest.NewSpanRecorder(), reader: sdkmetric.NewManualReader()}
	r.tp = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(r.spans))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(r.reader))
	inst, err := wfotel.New(append([]wfotel.Option{wfotel.WithTracerProvider(r.tp), wfotel.WithMeterProvider(mp)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	r.inst = inst
	return r
}

// inline runs fl inline under the rig.
func inline[In, Out any](r *rig, ctx context.Context, fl workflow.Flow[In, Out], in In) (Out, error) {
	return workflow.RunInline(ctx, fl, in, workflow.Intercept(r.inst.Interceptor()), workflow.Observe(r.inst.Observer()))
}

// onEngine runs one run of fl on the memory engine under the rig and waits
// for its end.
func onEngine[In, Out any](r *rig, fl workflow.Flow[In, Out], in In, opts ...workflow.StartOption) (Out, error) {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	eng := engine.New(memory.New(), engine.Poll(10*time.Millisecond), engine.Intercept(r.inst.Interceptor()), engine.Observe(r.inst.Observer()))
	w := eng.Worker()
	if err := w.Register(fl); err != nil {
		r.t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	defer func() {
		if err := w.Drain(ctx); err != nil {
			r.t.Error(err)
		}
		if err := <-errc; err != nil {
			r.t.Error(err)
		}
	}()
	h, err := fl.Start(ctx, eng, in, opts...)
	if err != nil {
		r.t.Fatal(err)
	}
	return h.Result(ctx)
}

// ended are the spans that ended, in the order they ended.
func (r *rig) ended() []sdktrace.ReadOnlySpan { return r.spans.Ended() }

// named are the ended spans with this name.
func (r *rig) named(name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range r.ended() {
		if s.Name() == name {
			out = append(out, s)
		}
	}
	return out
}

// attr is a span's attribute, and whether it has it.
func attr(s sdktrace.ReadOnlySpan, key string) (attribute.Value, bool) {
	for _, kv := range s.Attributes() {
		if string(kv.Key) == key {
			return kv.Value, true
		}
	}
	return attribute.Value{}, false
}

// metrics collects every metric.
func (r *rig) metrics() map[string]metricdata.Aggregation {
	r.t.Helper()
	var rm metricdata.ResourceMetrics
	if err := r.reader.Collect(context.Background(), &rm); err != nil {
		r.t.Fatal(err)
	}
	out := map[string]metricdata.Aggregation{}
	for _, sm := range rm.ScopeMetrics {
		if sm.Scope.Name != wfotel.ScopeName {
			r.t.Errorf("scope %q", sm.Scope.Name)
		}
		for _, m := range sm.Metrics {
			out[m.Name] = m.Data
		}
	}
	return out
}

// sum adds a counter's points whose attributes include want.
func (r *rig) sum(name string, want ...attribute.KeyValue) int64 {
	r.t.Helper()
	data, ok := r.metrics()[name].(metricdata.Sum[int64])
	if !ok {
		return 0
	}
	var n int64
	for _, p := range data.DataPoints {
		if has(p.Attributes, want) {
			n += p.Value
		}
	}
	return n
}

// count adds a histogram's sample counts whose attributes include want.
func (r *rig) count(name string, want ...attribute.KeyValue) uint64 {
	r.t.Helper()
	data, ok := r.metrics()[name].(metricdata.Histogram[float64])
	if !ok {
		return 0
	}
	var n uint64
	for _, p := range data.DataPoints {
		if has(p.Attributes, want) {
			n += p.Count
		}
	}
	return n
}

// keys are every attribute key of a metric's points.
func (r *rig) keys(name string) map[string]bool {
	r.t.Helper()
	out := map[string]bool{}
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
	}
	for _, s := range sets {
		for _, kv := range s.ToSlice() {
			out[string(kv.Key)] = true
		}
	}
	return out
}

func has(set attribute.Set, want []attribute.KeyValue) bool {
	for _, kv := range want {
		if v, ok := set.Value(kv.Key); !ok || v != kv.Value {
			return false
		}
	}
	return true
}
