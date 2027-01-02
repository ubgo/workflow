package ratelimit

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"sync"
	"time"

	"github.com/ubgo/workflow"
)

// MemoryBuckets is a BucketStore in this process. The zero value is ready to
// use. It forgets buckets that have drained, so a key for each customer does not make it
// grow for ever.
type MemoryBuckets struct {
	mu      sync.Mutex
	buckets map[string]bucketLevel
	sweepAt int // how many buckets there may be before put looks for empty ones
}

// minSweep is the least number of buckets that put looks through.
const minSweep = 1000

// put sets a bucket, with m.mu held. When their number has doubled since the last time it
// first forgets those that are empty at now, which are the same as none.
func (m *MemoryBuckets) put(key string, spec BucketSpec, l bucketLevel, now time.Time) {
	if m.buckets == nil {
		m.buckets, m.sweepAt = map[string]bucketLevel{}, minSweep
	}
	if len(m.buckets) >= m.sweepAt {
		maps.DeleteFunc(m.buckets, func(_ string, l bucketLevel) bool { return !l.empty.After(now) })
		m.sweepAt = max(minSweep, 2*len(m.buckets))
	}
	l.empty = l.updated.Add(WaitFor(l.units, spec))
	m.buckets[key] = l
}

// bucketLevel is how much one bucket held at a time.
type bucketLevel struct {
	units   float64
	updated time.Time
	empty   time.Time // when it has drained
}

// unitsAt is what is left at now of the units, after the leak since the update.
func (l bucketLevel) unitsAt(spec BucketSpec, now time.Time) float64 {
	if s := now.Sub(l.updated).Seconds(); s > 0 {
		return max(l.units-s*spec.LeakPerSecond, 0)
	}
	return l.units
}

// checkUnits refuses a cost that no store takes: one below zero would free units that
// others have taken, and an infinite one would never leak away.
func checkUnits(cost float64) error {
	if !(cost >= 0) || math.IsInf(cost, 0) {
		return fmt.Errorf("%w: ratelimit: a cost is a finite number of units, zero or more (got %v)", workflow.ErrMisuse, cost)
	}
	return nil
}

// Take implements BucketStore. A cost below zero, one that is not a finite number and
// one above the capacity are workflow.ErrMisuse.
func (m *MemoryBuckets) Take(_ context.Context, key string, spec BucketSpec, cost float64, now time.Time) (time.Duration, error) {
	if err := cmp.Or(checkKey(key), checkUnits(cost)); err != nil {
		return 0, err
	}
	if cost > spec.Capacity {
		return 0, fmt.Errorf("%w: ratelimit: a cost of %v never fits a bucket of %v", workflow.ErrMisuse, cost, spec.Capacity)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	bucket := m.buckets[key]
	units, at := bucket.unitsAt(spec, now), laterOf(bucket.updated, now)
	if over := units + cost - spec.Capacity; over > 0 {
		m.put(key, spec, bucketLevel{units: units, updated: at}, now)
		return waitToFit(over, spec, at, now), nil
	}
	m.put(key, spec, bucketLevel{units: units + cost, updated: at}, now)
	return 0, nil
}

// Reserve implements BucketStore. A cost below zero and one that is not a finite number
// are workflow.ErrMisuse.
func (m *MemoryBuckets) Reserve(_ context.Context, key string, spec BucketSpec, cost float64, now time.Time) (time.Duration, error) {
	if err := cmp.Or(checkKey(key), checkUnits(cost)); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	bucket := m.buckets[key]
	units, at := bucket.unitsAt(spec, now), laterOf(bucket.updated, now)
	m.put(key, spec, bucketLevel{units: units + cost, updated: at}, now)
	return waitToFit(units+cost-spec.Capacity, spec, at, now), nil
}

// Observe implements BucketStore. A level that is not a number is workflow.ErrMisuse:
// a bucket that took it in would have room for everything from then on.
func (m *MemoryBuckets) Observe(_ context.Context, key string, spec BucketSpec, level float64, now time.Time) error {
	if err := checkKey(key); err != nil {
		return err
	}
	if math.IsNaN(level) {
		return fmt.Errorf("%w: ratelimit: a level is a number", workflow.ErrMisuse)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	bucket := m.buckets[key]
	// A reading may raise the level but never lowers it: it frees no promised slot.
	units := max(min(max(level, 0), spec.Capacity), bucket.unitsAt(spec, now))
	m.put(key, spec, bucketLevel{units: units, updated: laterOf(bucket.updated, now)}, now)
	return nil
}

// waitToFit is how long until over units have drained from a bucket that was
// updated at the time at, for a worker whose clock says now: zero when nothing is
// over. The bucket's time may be ahead of this worker's clock: the wait counts
// from the bucket's.
func waitToFit(over float64, spec BucketSpec, at, now time.Time) time.Duration {
	if !(over > 0) {
		return 0
	}
	wait, ahead := WaitFor(over, spec), max(at.Sub(now), 0)
	if wait > time.Duration(math.MaxInt64)-ahead { // never wraps to a negative wait
		return time.Duration(math.MaxInt64)
	}
	return wait + ahead
}

// laterOf is the later of two times.
func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
