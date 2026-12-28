package enginetest_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow/sqlstore/enginetest"
)

var bucketT0 = time.Date(2026, 3, 29, 1, 30, 0, 0, time.UTC)

// TestBucketsLeak is lib/ratelimit's MemoryBuckets case on the SQL store:
// the same takes, observes and waits, to the nanosecond.
func TestBucketsLeak(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		m := e.Open(t, e.Loc(t)).Buckets()
		const capacity, leak = 2, 1
		for i, want := range []time.Duration{0, 0, time.Second} {
			if w, err := m.Take(ctx, "shop", capacity, leak, 1, bucketT0); err != nil || w != want {
				t.Fatalf("take %d: wait %v, err %v; want %v", i, w, err, want)
			}
		}
		if w, _ := m.Take(ctx, "other", capacity, leak, 1, bucketT0); w != 0 {
			t.Fatalf("another key waits %v: keys share a bucket", w)
		}
		if w, _ := m.Take(ctx, "shop", capacity, leak, 1, bucketT0.Add(500*time.Millisecond)); w != 500*time.Millisecond {
			t.Fatalf("half drained: wait %v, want 500ms", w)
		}
		if w, _ := m.Take(ctx, "shop", capacity, leak, 1, bucketT0.Add(time.Second)); w != 0 {
			t.Fatalf("drained by one: wait %v, want 0", w)
		}
		if err := m.Observe(ctx, "shop", capacity, leak, 9, bucketT0.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if w, _ := m.Take(ctx, "shop", capacity, leak, 1, bucketT0.Add(time.Second)); w != time.Second {
			t.Fatalf("after the upstream reported a full bucket: wait %v, want 1s", w)
		}
		if err := m.Observe(ctx, "shop", capacity, leak, -3, bucketT0.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if w, _ := m.Take(ctx, "shop", capacity, leak, 2, bucketT0.Add(time.Second)); w != 0 {
			t.Fatalf("after a level below 0 was clamped: wait %v, want 0", w)
		}

		// A worker whose clock is behind leaks nothing twice.
		t1 := bucketT0.Add(10 * time.Second)
		_, _ = m.Take(ctx, "k", capacity, leak, 2, t1)
		_, _ = m.Take(ctx, "k", capacity, leak, 0, bucketT0)
		if w, _ := m.Take(ctx, "k", capacity, leak, 1, t1.Add(500*time.Millisecond)); w != 500*time.Millisecond {
			t.Fatalf("after a call from a clock behind: wait %v, want 500ms", w)
		}
		_ = m.Observe(ctx, "k", capacity, leak, 1.5, bucketT0) // an observe from behind does not move the time back either
		if w, _ := m.Take(ctx, "k", capacity, leak, 1, t1.Add(500*time.Millisecond)); w != 500*time.Millisecond {
			t.Fatalf("after an observe from a clock behind: wait %v, want 500ms", w)
		}
	})
}

// TestBucketsShared: 200 takes at once from four stores on one database
// fit a bucket of 50 exactly 50 times.
func TestBucketsShared(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		loc := e.Loc(t)
		first := e.Open(t, loc).Buckets()
		stores := []interface {
			Take(context.Context, string, float64, float64, float64, time.Time) (time.Duration, error)
		}{first, e.Open(t, loc).Buckets(), e.Open(t, loc).Buckets(), e.Open(t, loc).Buckets()}
		var got atomic.Int32
		var wg sync.WaitGroup
		for i := range 200 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				w, err := stores[i%len(stores)].Take(ctx, "k", 50, 1, 1, bucketT0)
				if err != nil {
					t.Error(err)
					return
				}
				if w == 0 {
					got.Add(1)
				}
			}()
		}
		wg.Wait()
		if got.Load() != 50 {
			t.Fatalf("%d of 200 calls fit a bucket of 50", got.Load())
		}
	})
}
