package enginetest_test

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/lib/ratelimit"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// sqlBuckets is the adapter sqlstore.Buckets names: a ratelimit.BucketStore.
type sqlBuckets struct{ b *sqlstore.Buckets }

func (s sqlBuckets) Take(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, now time.Time) (time.Duration, error) {
	return s.b.Take(ctx, key, spec.Capacity, spec.LeakPerSecond, cost, now)
}

func (s sqlBuckets) Reserve(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, now time.Time) (time.Duration, error) {
	return s.b.Reserve(ctx, key, spec.Capacity, spec.LeakPerSecond, cost, now)
}

func (s sqlBuckets) Observe(ctx context.Context, key string, spec ratelimit.BucketSpec, level float64, now time.Time) error {
	return s.b.Observe(ctx, key, spec.Capacity, spec.LeakPerSecond, level, now)
}

// TestBucketStoresAgree holds MemoryBuckets and the SQL store to one rule:
// the same random takes, reservations, readings and steps of the clock get
// the same waits from both.
func TestBucketStoresAgree(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		fk := clock.NewFake(bucketT0)
		var mem, db ratelimit.BucketStore = &ratelimit.MemoryBuckets{}, sqlBuckets{e.Open(t, e.Loc(t), sqlstore.WithClock(fk)).Buckets()}
		spec := ratelimit.BucketSpec{Capacity: 10, LeakPerSecond: 2}
		seed := rand.Uint64()
		r := rand.New(rand.NewPCG(seed, 0))
		for i := range 400 {
			key, now, n := []string{"a", "b"}[r.IntN(2)], fk.Now(), float64(r.IntN(9))/2
			var a, b time.Duration
			var errA, errB error
			op := []string{"take", "reserve", "observe", "advance"}[r.IntN(4)]
			switch op {
			case "take":
				a, errA = mem.Take(ctx, key, spec, n, now)
				b, errB = db.Take(ctx, key, spec, n, now)
			case "reserve":
				a, errA = mem.Reserve(ctx, key, spec, n, now)
				b, errB = db.Reserve(ctx, key, spec, n, now)
			case "observe":
				n = float64(r.IntN(16)) - 2 // below 0 and above the capacity too
				errA, errB = mem.Observe(ctx, key, spec, n, now), db.Observe(ctx, key, spec, n, now)
			case "advance":
				fk.Advance(time.Duration(r.IntN(3000)) * time.Millisecond)
			}
			if errA != nil || errB != nil {
				t.Fatalf("seed %d, step %d, %s: %v, %v", seed, i, op, errA, errB)
			}
			if a != b {
				t.Fatalf("seed %d, step %d, %s of %v on %s: the memory store says %v, the SQL store %v", seed, i, op, n, key, a, b)
			}
		}
	})
}
