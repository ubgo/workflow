package otel

import (
	"fmt"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// Instrumentation makes the Interceptor and the Observer of one tracer and
// one meter. It keeps no state about runs, so one value serves every host.
type Instrumentation struct {
	cfg       config
	tracer    trace.Tracer
	tryDur    metric.Float64Histogram
	records   metric.Int64Counter
	callDur   metric.Float64Histogram
	runStatus metric.Int64Counter
	runEnds   metric.Int64Counter
}

// New builds the instrumentation. Give it to a host twice: its Interceptor
// (engine.Intercept, workflow.Intercept) and its Observer (engine.Observe,
// workflow.Observe). An error comes only from the meter.
func New(opts ...Option) (*Instrumentation, error) {
	c := config{spanName: SpanName, clock: clock.Real{}}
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
	if c.clock == nil {
		c.clock = clock.Real{}
	}
	i := &Instrumentation{cfg: c, tracer: c.tp.Tracer(ScopeName)}
	m := c.mp.Meter(ScopeName)
	var err error
	if i.tryDur, err = m.Float64Histogram(MetricTryDuration, metric.WithUnit("s"), metric.WithDescription("How long each try of a call took.")); err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricTryDuration, err)
	}
	if i.records, err = m.Int64Counter(MetricCallRecords, metric.WithDescription("Saved call records that end a try or a call, by status.")); err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricCallRecords, err)
	}
	if i.callDur, err = m.Float64Histogram(MetricCallDuration, metric.WithUnit("s"), metric.WithDescription("How long a finished call took, from its first try's start.")); err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricCallDuration, err)
	}
	if i.runStatus, err = m.Int64Counter(MetricRunStatus, metric.WithDescription("Changes of a run's status.")); err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricRunStatus, err)
	}
	if i.runEnds, err = m.Int64Counter(MetricRunEnds, metric.WithDescription("Runs that stopped, by status.")); err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricRunEnds, err)
	}
	return i, nil
}

// SpanName is the default span name: "workflow.do <action>", "workflow.run
// <id>" or "workflow.body". It never holds a run id or a call's count.
func SpanName(c workflow.CallInfo) string {
	switch c.Kind {
	case journal.KindBody:
		return "workflow.body"
	case journal.KindDo:
		return "workflow.do " + c.Action
	}
	id := c.Key
	if n := strings.LastIndexByte(id, '#'); n >= 0 {
		id = id[:n]
	}
	return "workflow." + string(c.Kind) + " " + id
}
