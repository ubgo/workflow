package ratelimit_test

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/lib/ratelimit"
)

type action struct {
	name string
	fn   func(context.Context, int) (int, error)
}

func (a action) Name() string                                 { return a.name }
func (a action) Run(ctx context.Context, in int) (int, error) { return a.fn(ctx, in) }

func act(name string, fn func(context.Context, int) (int, error)) action { return action{name, fn} }

var t0 = time.Date(2026, 3, 29, 1, 30, 0, 0, time.UTC)

func TestMemoryBucketsLeak(t *testing.T) {
	ctx := context.Background()
	spec := ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1}
	var m ratelimit.MemoryBuckets
	for i, want := range []time.Duration{0, 0, time.Second} {
		if w, err := m.Take(ctx, "shop", spec, 1, t0); err != nil || w != want {
			t.Fatalf("take %d: wait %v, err %v; want %v", i, w, err, want)
		}
	}
	if w, _ := m.Take(ctx, "other", spec, 1, t0); w != 0 {
		t.Fatalf("another key waits %v: keys share a bucket", w)
	}
	if w, _ := m.Take(ctx, "shop", spec, 1, t0.Add(500*time.Millisecond)); w != 500*time.Millisecond {
		t.Fatalf("half drained: wait %v, want 500ms", w)
	}
	if w, _ := m.Take(ctx, "shop", spec, 1, t0.Add(time.Second)); w != 0 {
		t.Fatalf("drained by one: wait %v, want 0", w)
	}
	if err := m.Observe(ctx, "shop", spec, 9, t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if w, _ := m.Take(ctx, "shop", spec, 1, t0.Add(time.Second)); w != time.Second {
		t.Fatalf("after the upstream reported a full bucket: wait %v, want 1s", w)
	}

	// A worker whose clock is behind leaks nothing twice.
	var skew ratelimit.MemoryBuckets
	t1 := t0.Add(10 * time.Second)
	_, _ = skew.Take(ctx, "k", spec, 2, t1)
	_, _ = skew.Take(ctx, "k", spec, 0, t0)
	if w, _ := skew.Take(ctx, "k", spec, 1, t1.Add(500*time.Millisecond)); w != 500*time.Millisecond {
		t.Fatalf("after a call from a clock behind: wait %v, want 500ms", w)
	}
	// A worker whose clock is behind waits from the bucket's time, not its own.
	if w, _ := skew.Take(ctx, "k", spec, 2, t1.Add(-time.Second)); w != 3*time.Second {
		t.Fatalf("a clock 1.5s behind: wait %v, want 3s (1.5s to drain, 1.5s to reach the bucket's time)", w)
	}
}

func TestObserveRefusesNaN(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(t0)
	l, _ := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	if err := l.Take(ctx, "k", 1); err != nil {
		t.Fatal(err)
	}
	if err := l.Observe(ctx, "k", math.NaN()); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("observe NaN: %v", err)
	}
	if err := l.Take(ctx, "k", 1); !errors.Is(err, ratelimit.ErrThrottled) {
		t.Fatalf("after a refused NaN the bucket is still full: %v", err)
	}
}

func TestMemoryBucketsShared(t *testing.T) {
	ctx := context.Background()
	spec := ratelimit.BucketSpec{Capacity: 50, LeakPerSecond: 1}
	var m ratelimit.MemoryBuckets
	var got atomic.Int32
	var wg sync.WaitGroup
	for range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if w, err := m.Take(ctx, "k", spec, 1, t0); err == nil && w == 0 {
				got.Add(1)
			}
		}()
	}
	wg.Wait()
	if got.Load() != 50 {
		t.Fatalf("%d of 200 calls fit a bucket of 50", got.Load())
	}
}

func TestNewAndWaitRefuseWhatCanNeverFit(t *testing.T) {
	for _, s := range []ratelimit.BucketSpec{{}, {Capacity: 1}, {LeakPerSecond: 1}, {Capacity: math.Inf(1), LeakPerSecond: 1}, {Capacity: math.NaN(), LeakPerSecond: 1}} {
		if _, err := ratelimit.New(nil, s); !errors.Is(err, workflow.ErrMisuse) {
			t.Fatalf("spec %+v: err %v, want ErrMisuse", s, err)
		}
	}
	l, err := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []float64{-1, 3, math.NaN()} {
		if _, err := l.Wait(context.Background(), "k", c); !errors.Is(err, workflow.ErrMisuse) || !workflow.IsPermanent(err) {
			t.Fatalf("cost %v: err %v, want a permanent ErrMisuse", c, err)
		}
	}
}

func TestTakeAndTakeOrSnooze(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(t0)
	l, _ := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	if err := l.Take(ctx, "k", 1); err != nil {
		t.Fatal(err)
	}
	if err := l.Take(ctx, "k", 1); !errors.Is(err, ratelimit.ErrThrottled) {
		t.Fatalf("a full bucket: err %v, want ErrThrottled", err)
	}
	if err := l.TakeOrSnooze(ctx, "k", 1); err == nil || errors.Is(err, ratelimit.ErrThrottled) {
		t.Fatalf("a full bucket: err %v, want a snooze", err)
	}
	clk.Advance(time.Second)
	if err := l.TakeOrSnooze(ctx, "k", 1); err != nil {
		t.Fatalf("after the leak: %v", err)
	}
}

// counting is a BucketStore that counts the takes that reach it.
type counting struct {
	ratelimit.MemoryBuckets
	takes atomic.Int32
}

func (c *counting) Take(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, now time.Time) (time.Duration, error) {
	c.takes.Add(1)
	return c.MemoryBuckets.Take(ctx, key, spec, cost, now)
}

// TestTakeHoldsCalls runs three calls behind a Take on a bucket that holds
// one: each waits for the leak, none spends a try of the limited call (its
// policy allows one), and the calls without a Take never wait.
func TestTakeHoldsCalls(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clk := clock.NewFake(t0)
	l, _ := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 1}, ratelimit.WithClock(clk))

	var runs, other atomic.Int32
	page := act("crm.page", func(_ context.Context, p int) (int, error) {
		runs.Add(1)
		return p, nil
	})
	free := act("crm.free", func(_ context.Context, p int) (int, error) {
		other.Add(1)
		return p, nil
	})
	fl := workflow.Define("crm.sync", func(ctx workflow.Ctx, pages int) (int, error) {
		n := 0
		for p := range pages {
			if err := ratelimit.Take(ctx, l, "crm", 1); err != nil {
				return 0, err
			}
			v, err := workflow.Do(ctx, "page", page, p, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
			if err != nil {
				return 0, err
			}
			if _, err := workflow.Do(ctx, "free", free, p); err != nil {
				return 0, err
			}
			n += v
		}
		return n, nil
	})
	got, err := workflow.RunInline(ctx, fl, 3, workflow.Store(journal.NewMemoryJournal()), workflow.Clock(clk))
	if err != nil || got != 3 {
		t.Fatalf("got %v, err %v; want 3", got, err)
	}
	if runs.Load() != 3 || other.Load() != 3 {
		t.Fatalf("page ran %d times, free %d; want 3 each", runs.Load(), other.Load())
	}
	if waited := clk.Now().Sub(t0); waited != 2*time.Second {
		t.Fatalf("the run took %v of clock time; three calls through a bucket of one take 2s, and the free calls none", waited)
	}
}

// TestTakeIsSaved: a pass that replays a Take draws nothing from the bucket,
// and its record says it has no effect to undo.
func TestTakeIsSaved(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clk := clock.NewFake(t0)
	store := &counting{}
	l, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 5, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	var passes atomic.Int32
	fl := workflow.Define("crm.saved", func(ctx workflow.Ctx, _ int) (int, error) {
		passes.Add(1)
		if err := ratelimit.Take(ctx, l, "crm", 1); err != nil {
			return 0, err
		}
		if err := workflow.Sleep(ctx, "nap", time.Minute); err != nil {
			return 0, err
		}
		return 1, nil
	})
	var mu sync.Mutex
	var recs []journal.Record
	watch := workflow.Observe(func(o workflow.Observed) {
		mu.Lock()
		defer mu.Unlock()
		if o.Record.Action == "ratelimit.take" && o.Record.Status == journal.StatusDone {
			recs = append(recs, o.Record)
		}
	})
	if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(journal.NewMemoryJournal()), workflow.Clock(clk), watch); err != nil {
		t.Fatal(err)
	}
	if passes.Load() < 2 || store.takes.Load() != 1 {
		t.Fatalf("%d passes drew %d times from the bucket; want one draw over at least two passes", passes.Load(), store.takes.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(recs) != 1 || recs[0].Kind != journal.KindDo || !recs[0].NoEffect {
		t.Fatalf("take records %+v: want one Do saved done, with no effect", recs)
	}
}

// TestTakeInARehearsal: a dry run passes a Take without drawing from the
// bucket, even a full one.
func TestTakeInARehearsal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clk := clock.NewFake(t0)
	store := &counting{}
	l, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	if err := l.Observe(ctx, "crm", 1); err != nil {
		t.Fatal(err)
	}
	fl := workflow.Define("crm.dry", func(ctx workflow.Ctx, _ int) (int, error) {
		return 1, ratelimit.Take(ctx, l, "crm", 1)
	})
	if _, err := workflow.RunInline(ctx, fl, 0, workflow.DryRun(), workflow.Clock(clk)); err != nil {
		t.Fatalf("a rehearsal: %v", err)
	}
	if n, waited := store.takes.Load(), clk.Now().Sub(t0); n != 0 || waited != 0 {
		t.Fatalf("a rehearsal drew %d times and waited %v; want neither", n, waited)
	}
}

// TestTakeRefusesWhatCanNeverFit: a cost the bucket can never hold fails at
// once, with no saved call.
func TestTakeRefusesWhatCanNeverFit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store := &counting{}
	l, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1})
	for _, c := range []float64{-1, 3, math.NaN(), math.Inf(1)} {
		var got error
		saved := 0
		fl := workflow.Define("crm.big", func(ctx workflow.Ctx, _ int) (int, error) {
			got = ratelimit.Take(ctx, l, "crm", c)
			return 0, nil
		})
		watch := workflow.Observe(func(o workflow.Observed) {
			if o.Record.Action == "ratelimit.take" {
				saved++
			}
		})
		if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(journal.NewMemoryJournal()), watch); err != nil {
			t.Fatalf("cost %v: the run failed: %v", c, err)
		}
		if !errors.Is(got, workflow.ErrMisuse) || !workflow.IsPermanent(got) || saved != 0 || store.takes.Load() != 0 {
			t.Fatalf("cost %v: err %v, %d saved, %d draws; want a permanent ErrMisuse and no call", c, got, saved, store.takes.Load())
		}
	}
}

// A huge bucket that leaks slowly waits the longest duration, never a
// negative one that would let a call through.
func TestWaitForNeverOverflows(t *testing.T) {
	spec := ratelimit.BucketSpec{Capacity: 1e18, LeakPerSecond: 1e-9}
	if d := ratelimit.WaitFor(1e18, spec); d <= 0 {
		t.Fatalf("wait %v", d)
	}
	// A full bucket an hour ahead of this worker: the wait saturates.
	var m ratelimit.MemoryBuckets
	if err := m.Observe(context.Background(), "k", spec, 1e18, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if d, err := m.Take(context.Background(), "k", spec, 1e18, t0); err != nil || d <= 0 {
		t.Fatalf("a full bucket ahead of this clock: wait %v (%v)", d, err)
	}
	if d := ratelimit.WaitFor(-1, spec); d != 0 {
		t.Fatalf("wait for nothing over: %v", d)
	}
}
