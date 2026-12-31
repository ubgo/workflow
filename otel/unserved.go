package otel

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// UnservedRuns are the runs of one version of a flow that wait although no
// living worker has the code of that version.
type UnservedRuns struct {
	Flow    string // the flow's name
	Version int    // the version that no living worker has
	Runs    int    // without the failed and changed ones: those wait for a person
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
// worker again, or that list had no answer.
//
// list returns no error, since this package has nobody to tell: when the store
// does not answer, log it there and return nil. The metrics of the whole app
// wait for list, so its ctx ends after five seconds, or sooner when the collection
// has less time; a list that does not heed it holds up every metric. A panic in
// it is dropped, and nothing is recorded for that collection.
//
// Unregister of the result ends it. Without a MeterProvider list is never
// called.
func (i *Instrumentation) WatchUnserved(list func(context.Context) []UnservedRuns) (metric.Registration, error) {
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
		guarded(func() {
			ctx, cancel := context.WithTimeout(ctx, askFor(ctx))
			defer cancel()
			runs = list(ctx)
		})
		for _, r := range runs {
			o.ObserveInt64(gauge, int64(r.Runs), metric.WithAttributes(attribute.String(AttrFlow, r.Flow), attribute.Int(AttrFlowVersion, r.Version)))
		}
		return nil // never an error: the SDK's periodic reader would then export no metric at all
	}, gauge)
	if err != nil {
		return nil, fmt.Errorf("otel: %s: %w", MetricRunsUnserved, err)
	}
	return reg, nil
}

// askAtMost bounds the question of WatchUnserved.
const askAtMost = 5 * time.Second

// askFor is how long list may take: at most half of what the collection has
// left, so that the other metrics can still be sent.
func askFor(ctx context.Context) time.Duration {
	if end, ok := ctx.Deadline(); ok {
		return min(askAtMost, time.Until(end)/2)
	}
	return askAtMost
}
