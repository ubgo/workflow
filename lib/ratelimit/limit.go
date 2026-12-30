// Package ratelimit limits calls to an outside API with a leaky bucket per
// key, counted by cost the way the upstream counts them.
//
// A Limit is used in two ways. In flow code, Take before the limited call
// reserves the next slot in the bucket in a saved call, then holds the run
// with workflow.Snooze until that slot is due: the run waits once, without
// spending a try or holding a worker, and a burst queues in slot order. Its
// results are saved, so a replay draws nothing. Inside an action,
// Limit.Take, TakeOrSnooze and Wait do the same for a cost only the action
// knows (a GraphQL query's cost).
//
// Take covers one pass of its call site only: the limited call's own
// retries, and a reset from that call or anything after the Take, keep the
// saved draw and draw nothing again. A call that is retried or may be reset
// draws inside its action with Limit.TakeOrSnooze, so every try draws.
//
// The bucket levels live in a BucketStore: MemoryBuckets in this process,
// or a shared store so several workers draw from one bucket. sqlstore.Buckets
// is one, on the app's database, behind a small adapter the app writes: its
// methods take plain numbers, since sqlstore does not import this package.
package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

// ErrThrottled means a bucket has no room for the call now. Take returns it
// marked with workflow.RetryAfter.
var ErrThrottled = errors.New("ratelimit: upstream rate limit reached")

// Limit is a leaky-bucket limit over a BucketStore. Build it with New.
type Limit struct {
	store     BucketStore
	spec      BucketSpec
	clk       clock.Clock
	drawRetry workflow.RetryPolicy
}

// DefaultDrawRetry is how Take's draw retries a store error: three tries,
// 100ms then 200ms apart.
var DefaultDrawRetry = workflow.RetryPolicy{Attempts: 3, Initial: 100 * time.Millisecond, Max: time.Second}

// Option changes a Limit.
type Option interface{ apply(*Limit) }

type optionFunc func(*Limit)

func (f optionFunc) apply(l *Limit) { f(l) }

// WithClock sets the clock the bucket leaks by; clock.Real by default. Give
// it the host's clock, so a snooze and the leak count the same time.
func WithClock(c clock.Clock) Option {
	return optionFunc(func(l *Limit) {
		if c != nil {
			l.clk = c
		}
	})
}

// WithDrawRetry sets how Take's draw retries a store error (DefaultDrawRetry
// by default). It is the draw's own policy: the flow's default never applies
// to Take's calls.
func WithDrawRetry(p workflow.RetryPolicy) Option {
	return optionFunc(func(l *Limit) { l.drawRetry = p })
}

// New returns a limit over store with spec. A nil store is a new
// MemoryBuckets. It refuses a spec that is not positive and finite, with an
// error wrapping workflow.ErrMisuse.
func New(store BucketStore, spec BucketSpec, opts ...Option) (*Limit, error) {
	if err := spec.validate(); err != nil {
		return nil, err
	}
	if store == nil {
		store = &MemoryBuckets{}
	}
	l := &Limit{store: store, spec: spec, clk: clock.Real{}, drawRetry: DefaultDrawRetry}
	for _, o := range opts {
		o.apply(l)
	}
	return l, nil
}

// Wait reserves cost units in key's bucket and returns zero, or reserves
// nothing and returns how long until cost fits. A cost outside
// 0..Capacity can never fit: it is a Permanent error wrapping
// workflow.ErrMisuse.
func (l *Limit) Wait(ctx context.Context, key string, cost float64) (time.Duration, error) {
	if err := l.checkCost(cost); err != nil {
		return 0, err
	}
	return l.store.Take(ctx, key, l.spec, cost, l.clk.Now())
}

// TakeOrSnooze reserves cost in key's bucket and returns nil, or, when it
// has no room, workflow.Snooze for as long as it needs: an action returns
// it as it is, and the call tries again then without spending a try.
func (l *Limit) TakeOrSnooze(ctx context.Context, key string, cost float64) error {
	wait, err := l.Wait(ctx, key, cost)
	if err != nil {
		return err
	}
	if wait > 0 {
		return workflow.Snooze(wait)
	}
	return nil
}

// Take is TakeOrSnooze for a try that should count: with no room it returns
// ErrThrottled marked with workflow.RetryAfter, so the call tries again
// once the bucket has room if its retry policy allows another try.
func (l *Limit) Take(ctx context.Context, key string, cost float64) error {
	wait, err := l.Wait(ctx, key, cost)
	if err != nil {
		return err
	}
	if wait > 0 {
		return workflow.RetryAfter(wait, fmt.Errorf("%w: key %q, room in %s", ErrThrottled, key, wait))
	}
	return nil
}

// Observe records the level the upstream reported for key, so the next
// Take counts calls other apps made on the same credential. Call it with
// each response's rate-limit header. A reading may raise the level but
// never lowers it (BucketStore.Observe), so it frees no slot already
// promised.
// A level that is not a number (a header that did not parse) is refused
// with workflow.ErrMisuse and changes nothing.
func (l *Limit) Observe(ctx context.Context, key string, level float64) error {
	if math.IsNaN(level) {
		return fmt.Errorf("%w: ratelimit: observed level %v for key %q", workflow.ErrMisuse, level, key)
	}
	return l.store.Observe(ctx, key, l.spec, level, l.clk.Now())
}
