package otel

import (
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Option is an option of New.
type Option func(*config)

type config struct {
	tp          trace.TracerProvider
	mp          metric.MeterProvider
	spanName    func(workflow.CallInfo) string
	runSpanName func(workflow.Observed) string
	keep        func(key string) bool
	tenant      string
	errorText   bool
	clock       clock.Clock
}

// WithTracerProvider sets where spans go. Without it no span is made: the
// global provider is never read.
func WithTracerProvider(tp trace.TracerProvider) Option { return func(c *config) { c.tp = tp } }

// WithMeterProvider sets where metrics go. Without it nothing is measured:
// the global provider is never read.
func WithMeterProvider(mp metric.MeterProvider) Option { return func(c *config) { c.mp = mp } }

// WithSpanName names a try's span. Keep the names to a small set: never a run
// id or a call key. When fn panics, SpanName names the span and the panic is
// dropped: the default name is the only sign of it.
func WithSpanName(fn func(workflow.CallInfo) string) Option {
	return func(c *config) { c.spanName = fn }
}

// WithRunSpanName names a run's span for one pass. Keep the names to a small
// set: never a run id. When fn panics, RunSpanName names the span and the panic
// is dropped: the default name is the only sign of it.
func WithRunSpanName(fn func(workflow.Observed) string) Option {
	return func(c *config) { c.runSpanName = fn }
}

// WithErrorText records the text of a run's error (the flow's own, a child
// flow's, an action's or a panic's, whichever the run ended with) and of a
// try's (the action's error, in the form the journal saves): its first line as
// the span's status description, and the whole of it, a panic's stack
// included, as an exception event. Without it a failed span has the status
// Error, the saved codes and, on a run's, the failed call's key, and nothing
// of the text, since the text may quote the input or a payload, and a sealing
// codec takes only the library's decode text out of what is saved.
func WithErrorText() Option { return func(c *config) { c.errorText = true } }

// WithLabels records the run labels with these keys on every try's span, as
// workflow.label.<key>. A run's span has none: a status notice carries no
// labels. Labels are off by default: they can carry customer ids into a trace
// backend. They never become metric attributes.
func WithLabels(keys ...string) Option {
	set := make(map[string]bool, len(keys))
	for _, k := range keys {
		set[k] = true
	}
	return func(c *config) { c.keep = func(k string) bool { return set[k] } }
}

// WithAllLabels records every run label on every try's span.
func WithAllLabels() Option { return func(c *config) { c.keep = func(string) bool { return true } } }

// WithTenant records the run label named key as workflow.tenant on every
// try's span. It is never a metric attribute.
func WithTenant(key string) Option { return func(c *config) { c.tenant = key } }

// WithClock sets the clock that gives every span its start and end, times a
// try for MetricTryDuration, and keeps a pass's last activity, at which a
// lost pass's span ends. Default: the real clock, which also stands in when
// clk panics.
func WithClock(clk clock.Clock) Option { return func(c *config) { c.clock = clk } }
