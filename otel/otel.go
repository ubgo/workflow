package otel

import (
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// Instrumentation makes the Hooks and the Observer of one tracer and one
// meter. The only state it keeps is the span of each run's pass open in this
// process, which the Observer opens and ends and the Hooks parent their spans
// from, and each run's last counted end, to drop a repeated one; both are
// bounded, and one value serves every host of the process.
type Instrumentation struct {
	cfg       config
	tracer    trace.Tracer
	runs      runSpans
	tryDur    metric.Float64Histogram
	records   metric.Int64Counter
	callDur   metric.Float64Histogram
	runStatus metric.Int64Counter
	runEnds   metric.Int64Counter
}

// New builds the instrumentation. Give it to a host twice: its Hooks
// (engine.Hook, workflow.Hook) and its Observer (engine.Observe,
// workflow.Observe). A try's span finds its run's span only when the same
// host has both. An error comes only from the meter.
func New(opts ...Option) (*Instrumentation, error) {
	c := config{spanName: SpanName, runSpanName: RunSpanName, clock: clock.Real{}}
	for _, o := range opts {
		o(&c)
	}
	if c.tp == nil {
		c.tp = tracenoop.NewTracerProvider()
	}
	if c.mp == nil {
		c.mp = metricnoop.NewMeterProvider()
	}
	if c.spanName == nil {
		c.spanName = SpanName
	}
	if c.runSpanName == nil {
		c.runSpanName = RunSpanName
	}
	if c.clock == nil {
		c.clock = clock.Real{}
	}
	i := &Instrumentation{cfg: c, tracer: c.tp.Tracer(ScopeName)}
	m := c.mp.Meter(ScopeName)
	var err error
	if i.tryDur, err = m.Float64Histogram(MetricTryDuration, metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(DurationBuckets()...), metric.WithDescription("How long each try of a call took.")); err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricTryDuration, err)
	}
	if i.records, err = m.Int64Counter(MetricCallRecords, metric.WithUnit("{record}"), metric.WithDescription("Saved call records that end a try or a call, by status.")); err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricCallRecords, err)
	}
	if i.callDur, err = m.Float64Histogram(MetricCallDuration, metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(DurationBuckets()...), metric.WithDescription("How long a finished call took, from its first try's start.")); err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricCallDuration, err)
	}
	if i.runStatus, err = m.Int64Counter(MetricRunStatus, metric.WithUnit("{change}"), metric.WithDescription("Changes of a run's status.")); err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricRunStatus, err)
	}
	if i.runEnds, err = m.Int64Counter(MetricRunEnds, metric.WithUnit("{run}"), metric.WithDescription("Runs that stopped, by status.")); err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricRunEnds, err)
	}
	return i, nil
}

// SpanName is the default name of a try's span: "workflow.do <action>" or
// "workflow.run". It never holds a run id or an author's call id, which can
// take many values; the call's key is the workflow.call.key attribute.
func SpanName(c workflow.CallInfo) string {
	switch c.Kind {
	case journal.KindDo:
		return "workflow.do " + c.Action
	}
	return "workflow." + string(c.Kind)
}

// RunSpanName is the default name of a run's span for one pass:
// "workflow.flow <flow>". The run's id is the workflow.run attribute.
func RunSpanName(o workflow.Observed) string { return "workflow.flow " + o.Flow }

// DurationBuckets are the bucket bounds, in seconds, of both duration
// histograms: 5 ms to an hour. A View in the app's MeterProvider replaces
// them.
func DurationBuckets() []float64 {
	return []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600}
}
