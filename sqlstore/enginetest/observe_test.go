package enginetest_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestBucketsObserveKeepsPendingReservations: a reading of the upstream's
// level never frees a slot already promised. Capacity 40, leak 2/s, 50 reservations: the last ten
// are due at 0.5s .. 5s. A reading of 1 then must not let the 51st jump the
// queue: it is due at 5.5s, after them. Nor does it once the queue is below
// capacity: only the leak lowers a level.
func TestBucketsObserveKeepsPendingReservations(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		fk := clock.NewFake(bucketT0)
		m := e.Open(t, e.Loc(t), sqlstore.WithClock(fk)).Buckets()
		const capacity, leak = 40, 2
		var last time.Duration
		for range 50 {
			w, err := m.Reserve(ctx, "q", capacity, leak, 1)
			if err != nil {
				t.Fatal(err)
			}
			last = w
		}
		if last != 5*time.Second {
			t.Fatalf("the 50th reservation: wait %v, want 5s", last)
		}
		if err := m.Observe(ctx, "q", capacity, leak, 1); err != nil {
			t.Fatal(err)
		}
		if w, err := m.Reserve(ctx, "q", capacity, leak, 1); err != nil || w != 5500*time.Millisecond {
			t.Fatalf("the 51st reservation after a reading of 1: wait %v, err %v; want 5.5s, after the queued ones", w, err)
		}
		// The queue drains: 51 units at 2/s is below capacity after 6s
		// (51 - 12 = 39). Those 39 are promised too: a reading of 1 leaves them.
		fk.Advance(6 * time.Second)
		if err := m.Observe(ctx, "q", capacity, leak, 1); err != nil {
			t.Fatal(err)
		}
		if w, _ := m.Take(ctx, "q", capacity, leak, 39); w != 19*time.Second {
			t.Fatalf("a take of 39 on a level of 39 after a reading of 1: wait %v, want 19s", w)
		}
		// A reading may raise the level, up to capacity.
		if err := m.Observe(ctx, "q", capacity, leak, 1000); err != nil {
			t.Fatal(err)
		}
		if w, _ := m.Reserve(ctx, "q", capacity, leak, 1); w != 500*time.Millisecond {
			t.Fatalf("a reservation after a reading above capacity: wait %v, want 0.5s (level held at capacity)", w)
		}
	})
}

// TestBucketsObserveRacesReserve: one caller reserves 41 slots of a bucket
// of 40 by one fixed clock, so the 41st is promised at 0.5s; then readings of
// 0 from another connection, as fast as they go, race 39 more reservations. A few of
// those wait for the next reading, so there are readings among them on any machine.
// Each reading and each reservation is one locked write on the leaked
// level, so no reading lowers a level: the waits rise by
// exactly 0.5s each, with no slot handed out twice and none skipped.
func TestBucketsObserveRacesReserve(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := limited(t, time.Minute)
		fk := clock.NewFake(bucketT0)
		loc := e.Loc(t)
		res := e.Open(t, loc, sqlstore.WithClock(fk)).Buckets()
		obs := e.Open(t, loc, sqlstore.WithClock(fk)).Buckets()
		const capacity, leak = 40, 2
		var waits []time.Duration
		for range 41 {
			w, err := res.Reserve(ctx, "q", capacity, leak, 1)
			if err != nil {
				t.Fatal(err)
			}
			waits = append(waits, w)
		}
		var wg sync.WaitGroup
		done := make(chan struct{})
		stop := sync.OnceFunc(func() { close(done); wg.Wait() })
		defer stop() // before the stores are closed
		var readings atomic.Int64
		var failed atomic.Bool
		var told bell
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				if err := obs.Observe(ctx, "q", capacity, leak, 0); err != nil {
					t.Errorf("a reading: %v", err)
					failed.Store(true)
				}
				readings.Add(1)
				told.ring()
				if failed.Load() {
					return
				}
			}
		})
		for i := range 39 {
			if i%10 == 0 {
				was := readings.Load()
				told.until(t, ctx, "the next reading", func() bool { return readings.Load() > was || failed.Load() })
			}
			w, err := res.Reserve(ctx, "q", capacity, leak, 1)
			if err != nil {
				t.Fatal(err)
			}
			waits = append(waits, w)
		}
		stop()
		if failed.Load() {
			return
		}
		var prev time.Duration
		for i, w := range waits {
			if w == 0 {
				if prev != 0 {
					t.Fatalf("reservation %d: wait 0 after a promised slot of %v: a reading freed it (waits %v)", i, prev, waits)
				}
				continue
			}
			if want := prev + 500*time.Millisecond; w != want {
				t.Fatalf("reservation %d: wait %v, want %v (waits %v)", i, w, want, waits)
			}
			prev = w
		}
		if prev == 0 {
			t.Fatalf("no reservation went past capacity (waits %v)", waits)
		}
	})
}
