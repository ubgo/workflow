package otel

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// UnservedRuns are the runs of one version of a flow that wait although no
// living worker has the code of that version.
type UnservedRuns struct {
	Flow    string
	Version int
	Runs    int // without the failed and changed ones: those wait for a person
}

// WatchUnserved measures MetricRunsUnserved: at each collection of the meter
// it asks list which runs have no worker, and records the answer. An app with
// an engine answers from Engine.Unserved, which already leaves out what has
// waited only a short time.
//
// A run without a worker makes no notice, so the Observer cannot count it: the
// store has to be asked. The answer is about the whole fleet, so watch in one
// process, or read the metric with max and never with sum. A version that is
// not in the answer has no point: a line that ends means that its runs have a
// worker again, or that the question failed. An error of list, and a panic in
// it, go to the error handler of the MeterProvider, and nothing is recorded
// for that collection.
//
// Unregister of the result ends it. Without a MeterProvider list is never
// called.
func (i *Instrumentation) WatchUnserved(list func(context.Context) ([]UnservedRuns, error)) (metric.Registration, error) {
	if list == nil {
		return nil, fmt.Errorf("otel: %s: no function to ask", MetricRunsUnserved)
	}
	m := i.cfg.mp.Meter(ScopeName)
	gauge, err := m.Int64ObservableGauge(MetricRunsUnserved, metric.WithUnit("{run}"), metric.WithDescription("Runs that wait although no living worker has their version."))
	if err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricRunsUnserved, err)
	}
	reg, err := m.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		var runs []UnservedRuns
		err := errors.New("the function it asks panicked")
		guarded(func() { runs, err = list(ctx) })
		if err != nil {
			return fmt.Errorf("otel: %s: %w", MetricRunsUnserved, err)
		}
		for _, r := range runs {
			o.ObserveInt64(gauge, int64(r.Runs), metric.WithAttributes(attribute.String(AttrFlow, r.Flow), attribute.Int(AttrFlowVersion, r.Version)))
		}
		return nil
	}, gauge)
	if err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricRunsUnserved, err)
	}
	return reg, nil
}
