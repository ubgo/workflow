package ratelimit

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Pick says which bucket a call draws from and at what cost. ok false lets
// the call through without taking anything.
type Pick func(c workflow.CallInfo) (key string, cost float64, ok bool)

// ForAction picks every Do of the named action, at cost from the bucket
// key. A run with one bucket per shop picks with its own Pick, from the
// run's labels.
func ForAction(action, key string, cost float64) Pick {
	return func(c workflow.CallInfo) (string, float64, bool) {
		return key, cost, c.Kind == journal.KindDo && c.Action == action
	}
}

// Interceptor holds every call pick chooses until its bucket has room: with
// room it takes the cost and runs the call; without, it returns
// workflow.Snooze and the call does not run. A cost the bucket can never
// hold fails the call at once (see Wait); a store error is the try's
// failure, under the call's retry rules. Each snooze counts toward the
// workflow package's limit of snoozes per call (100), so a bucket kept full
// for longer than about 100 of its waits fails the call; size the bucket, or
// call Wait in the step, when calls may queue that long. Such a failure, and
// a store error, are saved as a try that may have run (undo refuses it and a
// reset keeps its key), although the call never ran.
func (l *Limit) Interceptor(pick Pick) workflow.Interceptor {
	return func(ctx context.Context, c workflow.CallInfo, next func(context.Context) error) error {
		key, cost, ok := pick(c)
		if !ok {
			return next(ctx)
		}
		if err := l.TakeOrSnooze(ctx, key, cost); err != nil {
			return err
		}
		return next(ctx)
	}
}
