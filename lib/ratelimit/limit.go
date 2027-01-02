package ratelimit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

// ErrThrottled means a bucket has no room for the call now. Limit.Take returns
// it marked with workflow.RetryAfter, so the retry waits until there is room.
var ErrThrottled = errors.New("ratelimit: upstream rate limit reached")

// Limit is a leaky-bucket limit over a BucketStore. Build it with New.
type Limit struct {
	store     BucketStore
	spec      BucketSpec
	clock     clock.Clock
	drawRetry workflow.RetryPolicy
}

// DefaultDrawRetry is how Hold's draw retries a store error: three tries,
// 100ms then 200ms apart.
var DefaultDrawRetry = workflow.RetryPolicy{Attempts: 3, Initial: 100 * time.Millisecond, Max: time.Second}

// Option changes a Limit.
type Option func(*Limit)

// WithClock sets the clock the bucket leaks by; clock.Real by default. Give
// it the host's clock, so a snooze and the leak count the same time.
func WithClock(c clock.Clock) Option {
	return func(l *Limit) {
		if c != nil {
			l.clock = c
		}
	}
}

// WithDrawRetry sets how Hold's draw retries a store error (DefaultDrawRetry
// by default). It is the draw's own policy: the flow's default never applies
// to Hold's calls.
func WithDrawRetry(p workflow.RetryPolicy) Option {
	return func(l *Limit) { l.drawRetry = p }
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
	l := &Limit{store: store, spec: spec, clock: clock.Real{}, drawRetry: DefaultDrawRetry}
	for _, o := range opts {
		if o != nil {
			o(l)
		}
	}
	return l, nil
}

// TryTake reserves cost units in key's bucket and returns zero, or reserves
// nothing and returns how long until cost fits. It never waits, and a call made
// although the answer was not zero is over the limit. A cost outside
// 0..Capacity can never fit: it is a Permanent error wrapping
// workflow.ErrMisuse. So is a key that is not UTF-8 or has a zero byte.
func (l *Limit) TryTake(ctx context.Context, key string, cost float64) (time.Duration, error) {
	if err := cmp.Or(checkKey(key), l.checkCost(cost)); err != nil {
		return 0, err
	}
	return l.store.Take(ctx, key, l.spec, cost, l.clock.Now())
}

// TakeOrSnooze reserves cost in key's bucket and returns nil, or, when it has no room,
// workflow.Snooze for as long as it needs: an action returns it as it is, and the call tries
// again then without spending a try. A call is put off at most 100 times (workflow.Snooze),
// and one that comes back may find the room taken by another. So where many calls wait for a
// small bucket, use Take, and give the call a Retry with an Until, an Initial and no Attempts.
// All that find no room are told the same time, and most ask in vain again: give their flow a
// LimitBy of a few, so that only those ask. No ReleaseWhileWaiting there: it would let the
// place go while the call waits, and all would ask again.
func (l *Limit) TakeOrSnooze(ctx context.Context, key string, cost float64) error {
	wait, err := l.TryTake(ctx, key, cost)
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
	wait, err := l.TryTake(ctx, key, cost)
	if err != nil {
		return err
	}
	if wait > 0 {
		return workflow.RetryAfter(wait, fmt.Errorf("%w: key %q, room in %s", ErrThrottled, key, wait))
	}
	return nil
}

// Observe records the level the upstream reported for key, so the next
// draw counts calls other apps made on the same credential. Call it with
// each response's rate-limit header. A reading may raise the level but
// never lowers it (BucketStore.Observe), so it frees no slot already
// promised.
//
// A level that is not a number (a header that did not parse) is refused
// with workflow.ErrMisuse and changes nothing.
func (l *Limit) Observe(ctx context.Context, key string, level float64) error {
	if err := checkKey(key); err != nil {
		return err
	}
	if math.IsNaN(level) {
		return fmt.Errorf("%w: ratelimit: observed level %v for key %q", workflow.ErrMisuse, level, key)
	}
	return l.store.Observe(ctx, key, l.spec, level, l.clock.Now())
}

// checkCost refuses a cost the bucket can never hold.
func (l *Limit) checkCost(cost float64) error {
	if !(cost >= 0 && cost <= l.spec.Capacity) || math.IsNaN(cost) {
		return workflow.Permanent(fmt.Errorf("%w: ratelimit: cost %v is outside 0..%v", workflow.ErrMisuse, cost, l.spec.Capacity))
	}
	return nil
}
