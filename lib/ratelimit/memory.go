package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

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
	// A reading may raise the level but never lowers it: it frees no promised slot.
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
