package otel_test

import (
	"context"
	"fmt"
	"log"
	"time"

	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/otel"
)

// An engine whose runs are traced and measured. The providers here do nothing:
// an app gives the ones it made with the OpenTelemetry SDK.
func Example() {
	traces, metrics := tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider()

	inst, err := otel.New(
		otel.WithTracerProvider(traces),
		otel.WithMeterProvider(metrics),
		otel.WithLabels("team"), // this label goes on the spans, no other
	)
	if err != nil {
		log.Fatal(err)
	}
	// The engine needs both: a try's span finds its run's span only then.
	eng := engine.New(memory.New(), engine.Observe(inst.Observer()), engine.Hook(inst.Hooks()))

	pay := workflow.Define("pay", func(ctx workflow.Ctx, order string) (string, error) {
		return workflow.Run(ctx, "charge", func(context.Context) (string, error) { return "paid " + order, nil })
	})
	ctx := context.Background()
	worker := eng.Worker()
	if err := worker.Register(pay); err != nil {
		log.Fatal(err)
	}
	go func() { _ = worker.Start(ctx) }()

	run, err := pay.Start(ctx, eng, "order-1", workflow.Labels(map[string]string{"team": "shop"}))
	if err != nil {
		log.Fatal(err)
	}
	out, err := run.Result(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(out)

	// At the end of the process: first the worker, then this, then the providers.
	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	if err := inst.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
	// Output:
	// paid order-1
}

// The gauge of the runs that no worker can take, for an alert after a deploy
// that left an old version without a worker. Do this in one process of the app.
func ExampleInstrumentation_WatchUnserved() {
	inst, err := otel.New(otel.WithMeterProvider(metricnoop.NewMeterProvider())) // an app gives its own
	if err != nil {
		log.Fatal(err)
	}
	eng := engine.New(memory.New(), engine.StartOnly())

	watch, err := inst.WatchUnserved(func(ctx context.Context) []otel.UnservedRuns {
		versions, err := eng.Unserved(ctx, 5*time.Minute) // a run that waits less is no alarm
		if err != nil {
			log.Print(err)
			return nil
		}
		var out []otel.UnservedRuns
		for _, v := range versions {
			out = append(out, otel.UnservedRuns{Flow: v.Flow, Version: v.Pin, Runs: v.ForWorkers()})
		}
		return out
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = watch.Unregister() }()
}

// Span names with the flow in them, for a backend that groups by name. Keep a
// run's id and a call's key out: each new name is one more group.
func ExampleWithRunSpanName() {
	name := func(o workflow.Observed) string { return fmt.Sprintf("%s v%d", o.Flow, o.Version) }
	if _, err := otel.New(otel.WithRunSpanName(name)); err != nil {
		log.Fatal(err)
	}

	run := workflow.Observed{Run: "r1", Flow: "pay", Version: 2}
	fmt.Println(otel.RunSpanName(run)) // the name without the option
	fmt.Println(name(run))
	// Output:
	// workflow.flow pay
	// pay v2
}
