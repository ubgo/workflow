package ratelimit_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ubgo/workflow/lib/ratelimit"
)

// table has the methods of *sqlstore.Buckets, which is what your program puts here.
type table interface {
	Take(ctx context.Context, key string, capacity, leakPerSecond, cost float64) (time.Duration, error)
	Reserve(ctx context.Context, key string, capacity, leakPerSecond, cost float64) (time.Duration, error)
	Observe(ctx context.Context, key string, capacity, leakPerSecond, level float64) error
}

// shared keeps the buckets in a table, for every process on that database.
type shared struct{ b table }

func (s shared) Take(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
	return s.b.Take(ctx, key, spec.Capacity, spec.LeakPerSecond, cost)
}

func (s shared) Reserve(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
	return s.b.Reserve(ctx, key, spec.Capacity, spec.LeakPerSecond, cost)
}

func (s shared) Observe(ctx context.Context, key string, spec ratelimit.BucketSpec, level float64, _ time.Time) error {
	return s.b.Observe(ctx, key, spec.Capacity, spec.LeakPerSecond, level)
}

// inMemory stands for the table, so that the example runs without a database.
type inMemory struct{ m ratelimit.MemoryBuckets }

func (t *inMemory) Take(ctx context.Context, key string, capacity, leak, cost float64) (time.Duration, error) {
	return t.m.Take(ctx, key, ratelimit.BucketSpec{Capacity: capacity, LeakPerSecond: leak}, cost, time.Now())
}

func (t *inMemory) Reserve(ctx context.Context, key string, capacity, leak, cost float64) (time.Duration, error) {
	return t.m.Reserve(ctx, key, ratelimit.BucketSpec{Capacity: capacity, LeakPerSecond: leak}, cost, time.Now())
}

func (t *inMemory) Observe(ctx context.Context, key string, capacity, leak, level float64) error {
	return t.m.Observe(ctx, key, ratelimit.BucketSpec{Capacity: capacity, LeakPerSecond: leak}, level, time.Now())
}

// Two processes draw from one bucket. With sqlstore write shared{store.Buckets()}.
func Example_sharedByAllProcesses() {
	b := &inMemory{}
	for _, process := range []string{"first", "second"} {
		limit, err := ratelimit.New(shared{b}, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 0.001})
		if err != nil {
			log.Fatal(err)
		}
		wait, err := limit.TryTake(context.Background(), "alice's shop", 1)
		fmt.Println(process, "must wait:", wait > 0, err)
	}
	// Output:
	// first must wait: false <nil>
	// second must wait: true <nil>
}
