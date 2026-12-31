//go:build !v02

package main

import (
	"context"
	"strconv"

	"github.com/ubgo/workflow"
)

// Flow names.
const (
	flowJob     = "bench-job"     // a plain job: a flow with no saved calls
	flowBacklog = "bench-backlog" // a plain job no measured worker serves
	flowHold    = "bench-hold"    // parks on a signal while holding a limit slot
	flowLimited = "bench-limited" // a plain job under the same limit key
	flowCalls   = "bench-calls"   // a flow of N saved calls
	limitKey    = "bench:shared"
	limitMax    = 10_000_000
)

var goSignal = workflow.NewSignal[int]("go")

// jobFlow is the plain job: decode, record, return.
func jobFlow(name string, rec *recorder) workflow.Flow[msg, int] {
	return workflow.Define(name, func(_ workflow.Ctx, m msg) (int, error) {
		rec.handle(m)
		return 0, nil
	})
}

// callsFlow runs calls saved calls, then records.
func callsFlow(rec *recorder, calls int) workflow.Flow[msg, int] {
	return workflow.Define(flowCalls, func(ctx workflow.Ctx, m msg) (int, error) {
		sum := 0
		for i := range calls {
			v, err := workflow.Run(ctx, "c"+strconv.Itoa(i), func(context.Context) (int, error) { return i, nil })
			if err != nil {
				return 0, err
			}
			sum += v
		}
		rec.handle(m)
		return sum, nil
	})
}

// holdFlow parks on a signal while holding a slot of the shared key.
func holdFlow(entered func()) workflow.Flow[msg, int] {
	return workflow.Define(flowHold, func(ctx workflow.Ctx, _ msg) (int, error) {
		entered()
		return workflow.Wait(ctx, "w", goSignal)
	}, workflow.Accepts(goSignal)).LimitBy(limitMax, func(msg) string { return limitKey })
}

// limitedFlow is the plain job under the shared key.
func limitedFlow(rec *recorder) workflow.Flow[msg, int] {
	return jobFlow(flowLimited, rec).LimitBy(limitMax, func(msg) string { return limitKey })
}

// starter is the enqueue of a flow on a host.
func starter(fl workflow.Flow[msg, int], h workflow.Host) enqueueFunc {
	return func(ctx context.Context, m msg) error {
		_, err := fl.Start(ctx, h, m)
		return err
	}
}
