package ratelimit

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/ubgo/workflow"
)

// BucketSpec is a leaky bucket: it holds at most Capacity units of cost and
// drains LeakPerSecond units every second. A call of cost c fits when the
// level plus c is at most Capacity. Shopify's REST limit is Capacity 40,
// LeakPerSecond 2 with cost 1 per call; its GraphQL limit is cost based
// (Capacity 1000, LeakPerSecond 50, a cost per query).
type BucketSpec struct {
	Capacity      float64
	LeakPerSecond float64
}

func (s BucketSpec) validate() error {
	if !(s.Capacity > 0) || !(s.LeakPerSecond > 0) || math.IsInf(s.Capacity, 0) || math.IsInf(s.LeakPerSecond, 0) {
		return fmt.Errorf("%w: ratelimit: a bucket needs a positive, finite Capacity and LeakPerSecond (got %v, %v)", workflow.ErrMisuse, s.Capacity, s.LeakPerSecond)
	}
	return nil
}

// BucketStore holds bucket levels per key (one key per credential or shop).
// MemoryBuckets keeps them in this process; a shared store (sqlstore's)
// makes every worker draw from one bucket, which an upstream limit per
// credential needs once more than one process calls it.
//
// A store applies the leak itself, from the now it is given, and is safe
// for concurrent use. Take checks and adds in one atomic step.
type BucketStore interface {
	// Take adds cost to key's level and returns zero when it fits;
	// otherwise it adds nothing and returns how long until it would fit.
	Take(ctx context.Context, key string, spec BucketSpec, cost float64, now time.Time) (wait time.Duration, err error)

	// Reserve adds cost to key's level always, even past Capacity, and
	// returns how long until the reserved units fit: zero when they fit
	// now. It is the next slot of a queue (GCRA), so callers that reserve
	// one after another get due times in the order they reserved.
	Reserve(ctx context.Context, key string, spec BucketSpec, cost float64, now time.Time) (wait time.Duration, err error)

	// Observe takes in what the upstream reported for key (Shopify's "32/40"
	// call-limit header, a GraphQL throttle status), so the bucket counts
	// calls made by other apps on the same credential too. The reading is
	// clamped to 0..Capacity; it is never NaN (Limit refuses that).
	//
	// A reading may raise the level but never lowers it below the
	// reservations still pending: the new level is the larger of the reading
	// and the level after the leak. The level holds every reservation not yet
	// drained, some above Capacity, and the upstream has not seen the calls
	// still waiting for their slot; a lower reading would free slots already
	// promised and let a new call run ahead of them. Every store, sqlstore's
	// included, follows this rule.
	//
	// A store never moves a bucket's time backwards: a now older than the
	// last one it saw (clocks of two workers apart) leaks nothing.
	Observe(ctx context.Context, key string, spec BucketSpec, level float64, now time.Time) error
}

// MemoryBuckets is a BucketStore in this process. The zero value is ready to
// use.
type MemoryBuckets struct {
	mu      sync.Mutex
	buckets map[string]level
}

type level struct {
	n  float64
	at time.Time
}

// drained is l at now, after leaking since l.at.
func (l level) drained(spec BucketSpec, now time.Time) float64 {
	if s := now.Sub(l.at).Seconds(); s > 0 {
		return max(l.n-s*spec.LeakPerSecond, 0)
	}
	return l.n
}

// Take implements BucketStore.
func (m *MemoryBuckets) Take(_ context.Context, key string, spec BucketSpec, cost float64, now time.Time) (time.Duration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.buckets == nil {
		m.buckets = map[string]level{}
	}
	b := m.buckets[key]
	n, at := b.drained(spec, now), later(b.at, now)
	if over := n + cost - spec.Capacity; over > 0 {
		m.buckets[key] = level{n: n, at: at}
		return waitOver(over, spec, at, now), nil
	}
	m.buckets[key] = level{n: n + cost, at: at}
	return 0, nil
}

// Reserve implements BucketStore.
func (m *MemoryBuckets) Reserve(_ context.Context, key string, spec BucketSpec, cost float64, now time.Time) (time.Duration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.buckets == nil {
		m.buckets = map[string]level{}
	}
	b := m.buckets[key]
	n, at := b.drained(spec, now), later(b.at, now)
	m.buckets[key] = level{n: n + cost, at: at}
	return waitOver(n+cost-spec.Capacity, spec, at, now), nil
}

// Observe implements BucketStore.
func (m *MemoryBuckets) Observe(_ context.Context, key string, spec BucketSpec, n float64, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.buckets == nil {
		m.buckets = map[string]level{}
	}
	b := m.buckets[key]
	// Never below what is still pending: a reading frees no promised slot.
	m.buckets[key] = level{n: max(min(max(n, 0), spec.Capacity), b.drained(spec, now)), at: later(b.at, now)}
	return nil
}

// waitOver is how long until over units have drained from a bucket whose
// time is at, read by a worker whose clock says now: zero when nothing is
// over. The bucket's time may be ahead of this worker's clock: it waits from
// it.
func waitOver(over float64, spec BucketSpec, at, now time.Time) time.Duration {
	if !(over > 0) {
		return 0
	}
	w, ahead := WaitFor(over, spec), max(at.Sub(now), 0)
	if w > time.Duration(math.MaxInt64)-ahead { // never wraps to a negative wait
		return time.Duration(math.MaxInt64)
	}
	return w + ahead
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// WaitFor is how long spec takes to drain over units, rounded up to the
// nanosecond: the wait a store returns when a call is over units too big.
// A shared store uses it so every store answers alike.
func WaitFor(over float64, spec BucketSpec) time.Duration {
	d := math.Ceil(over / spec.LeakPerSecond * float64(time.Second))
	if !(d < math.MaxInt64) { // a huge bucket that leaks slowly: never a negative wait
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(max(d, 0))
}
