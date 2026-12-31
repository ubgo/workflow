package ratelimit_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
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
		if _, err := l.TryTake(context.Background(), "k", c); !errors.Is(err, workflow.ErrMisuse) || !workflow.IsPermanent(err) {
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

// counting is a BucketStore that counts the draws that reach it: Hold's
// reservations in draws, an action's Limit.Take and TakeOrSnooze in takes.
type counting struct {
	ratelimit.MemoryBuckets
	draws atomic.Int32
	takes atomic.Int32
}

func (c *counting) Take(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, now time.Time) (time.Duration, error) {
	c.takes.Add(1)
	return c.MemoryBuckets.Take(ctx, key, spec, cost, now)
}

func (c *counting) Reserve(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, now time.Time) (time.Duration, error) {
	c.draws.Add(1)
	return c.MemoryBuckets.Reserve(ctx, key, spec, cost, now)
}

// takes keeps what one run's Hold calls saved: each draw's due time and each
// wait's snoozes, by call key.
type takes struct {
	mu      sync.Mutex
	due     map[string]time.Time
	snoozes map[string]int
	effect  int // done Hold records saved without NoEffect
}

func (k *takes) observe() workflow.InlineOption {
	k.due, k.snoozes = map[string]time.Time{}, map[string]int{}
	return workflow.Observe(func(o workflow.Observed) {
		r := o.Record
		if r.Status != journal.StatusDone || (r.Action != "ratelimit.take" && r.Action != "ratelimit.wait") {
			return
		}
		k.mu.Lock()
		defer k.mu.Unlock()
		if !r.NoEffect {
			k.effect++
		}
		if r.Action == "ratelimit.wait" {
			k.snoozes[r.Key] = r.Snoozes
			return
		}
		var due time.Time
		if err := json.Unmarshal(r.Output, &due); err == nil {
			k.due[r.Key] = due
		}
	})
}

// maxSnoozes is the most snoozes any wait made.
func (k *takes) maxSnoozes() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	n := 0
	for _, s := range k.snoozes {
		n = max(n, s)
	}
	return n
}

// TestHoldWaitsForItsSlot runs three calls behind a Hold on a bucket that holds
// one: each waits once for its slot, none spends a try of the limited call
// (its policy allows one), and the calls without a Hold never wait.
func TestHoldWaitsForItsSlot(t *testing.T) {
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
			if err := ratelimit.Hold(ctx, "page.limit", l, "crm", 1); err != nil {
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
	var k takes
	got, err := workflow.RunInline(ctx, fl, 3, workflow.Store(newStore()), workflow.Clock(clk), k.observe())
	if err != nil || got != 3 {
		t.Fatalf("got %v, err %v; want 3", got, err)
	}
	if runs.Load() != 3 || other.Load() != 3 {
		t.Fatalf("page ran %d times, free %d; want 3 each", runs.Load(), other.Load())
	}
	if waited := clk.Now().Sub(t0); waited != 2*time.Second {
		t.Fatalf("the run took %v of clock time; three calls through a bucket of one take 2s, and the free calls none", waited)
	}
	// One clock for host and bucket: a wait wakes at its due time, so it
	// snoozes once at most.
	if n := k.maxSnoozes(); n > 1 || len(k.snoozes) != 3 || k.effect != 0 {
		t.Fatalf("waits %v snoozed up to %d times, %d records with an effect; want 3 waits, each at most once, none with an effect", k.snoozes, n, k.effect)
	}
}

// TestHoldBurst: 200 runs take from a bucket of one that leaks 50 a second,
// all at once. Each draw reserves its own slot, so every run succeeds, waits
// once, and its limited call runs no earlier than its slot; the slots are
// 1/50 s apart, one per run, in the order the runs drew.
func TestHoldBurst(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const n = 200
	const slack = time.Millisecond
	spec := ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 50}
	l, _ := ratelimit.New(nil, spec)
	var mu sync.Mutex
	ran := map[int]time.Time{}
	call := act("crm.call", func(_ context.Context, i int) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		ran[i] = time.Now()
		return i, nil
	})
	fl := workflow.Define("crm.burst", func(ctx workflow.Ctx, i int) (int, error) {
		if err := ratelimit.Hold(ctx, "call.limit", l, "crm", 1); err != nil {
			return 0, err
		}
		return workflow.Do(ctx, "call", call, i)
	})
	ks := make([]takes, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = workflow.RunInline(ctx, fl, i, workflow.Store(newStore()), ks[i].observe())
		}()
	}
	wg.Wait()
	type slot struct {
		due, ran time.Time
		i        int
	}
	var slots []slot
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("run %d: %v", i, errs[i])
		}
		if s := ks[i].maxSnoozes(); s > 1 {
			t.Fatalf("run %d snoozed %d times; a wait on the bucket's own clock wakes at its slot, so once at most", i, s)
		}
		due, ok := ks[i].due["call.limit#0"]
		if !ok {
			t.Fatalf("run %d saved no draw: %v", i, ks[i].due)
		}
		// Wall times: a due time saved as JSON loses the monotonic reading, and
		// the wall clock may be slewed by a few microseconds meanwhile.
		if ran[i].Before(due.Add(-slack)) {
			t.Fatalf("run %d called at %v, before its slot at %v", i, ran[i], due)
		}
		slots = append(slots, slot{due, ran[i], i})
	}
	slices.SortFunc(slots, func(a, b slot) int { return a.due.Compare(b.due) })
	gap := time.Second / 50
	for k := 1; k < n; k++ {
		// Two runs in one slot would be 0 apart; slack only absorbs clock slew.
		if d := slots[k].due.Sub(slots[k-1].due); d < gap-slack {
			t.Fatalf("slots %d and %d are %v apart, want %v: two runs share a slot", slots[k-1].i, slots[k].i, d, gap)
		}
	}
}

// TestHoldInBranches: two workflow.Go branches each take, under their own
// ids, then make their call; the second waits for its slot.
func TestHoldInBranches(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clk := clock.NewFake(t0)
	l, _ := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	page := act("crm.page", func(_ context.Context, p int) (int, error) { return p, nil })
	branch := func(name string, p int) func(workflow.Ctx) (int, error) {
		return func(ctx workflow.Ctx) (int, error) {
			if err := ratelimit.Hold(ctx, name+".limit", l, "crm", 1); err != nil {
				return 0, err
			}
			return workflow.Do(ctx, name, page, p)
		}
	}
	fl := workflow.Define("crm.branches", func(ctx workflow.Ctx, _ int) (int, error) {
		a := workflow.Go(ctx, branch("a", 1))
		b := workflow.Go(ctx, branch("b", 2))
		x, err := a.Get(ctx)
		if err != nil {
			return 0, err
		}
		y, err := b.Get(ctx)
		return x + y, err
	})
	var k takes
	got, err := workflow.RunInline(ctx, fl, 0, workflow.Store(newStore()), workflow.Clock(clk), k.observe())
	if err != nil || got != 3 {
		t.Fatalf("got %v, err %v; want 3", got, err)
	}
	if waited := clk.Now().Sub(t0); waited != time.Second {
		t.Fatalf("two branches through a bucket of one took %v of clock time, want 1s", waited)
	}
	if len(k.due) != 2 || k.maxSnoozes() > 1 {
		t.Fatalf("draws %v, waits %v: want one draw per branch, each wait at most one snooze", k.due, k.snoozes)
	}
}

// flaky is a BucketStore whose Reserve fails the first fails times.
type flaky struct {
	ratelimit.MemoryBuckets
	fails atomic.Int32
}

func (f *flaky) Reserve(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, now time.Time) (time.Duration, error) {
	if f.fails.Add(-1) >= 0 {
		return 0, errors.New("store unreachable")
	}
	return f.MemoryBuckets.Reserve(ctx, key, spec, cost, now)
}

// TestHoldOwnPolicies: a flow whose default policy has an Until shorter than
// the wait still waits its slot out, and a store error is retried under the
// Limit's draw policy, not the flow's (which here retries nothing).
func TestHoldOwnPolicies(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clk := clock.NewFake(t0)
	l, _ := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 0.1}, ratelimit.WithClock(clk))
	fl := workflow.Define("crm.until", func(ctx workflow.Ctx, _ int) (int, error) {
		for _, id := range []string{"first", "second"} {
			if err := ratelimit.Hold(ctx, id, l, "crm", 1); err != nil {
				return 0, err
			}
		}
		return 1, nil
	}, workflow.Retry(workflow.RetryPolicy{Attempts: 3, Until: 5 * time.Second}))
	if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(newStore()), workflow.Clock(clk)); err != nil {
		t.Fatalf("a 10s slot under a flow whose Until is 5s: %v", err)
	}
	if waited := clk.Now().Sub(t0); waited != 10*time.Second {
		t.Fatalf("waited %v, want the 10s slot", waited)
	}

	once := func(opts ...ratelimit.Option) error {
		store := &flaky{}
		store.fails.Store(1)
		l, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 1}, append(opts, ratelimit.WithClock(clk))...)
		fl := workflow.Define("crm.flaky", func(ctx workflow.Ctx, _ int) (int, error) {
			return 1, ratelimit.Hold(ctx, "limit", l, "crm", 1)
		})
		_, err := workflow.RunInline(ctx, fl, 0, workflow.Store(newStore()), workflow.Clock(clk))
		return err
	}
	if err := once(); err != nil {
		t.Fatalf("one store error under the default draw policy: %v", err)
	}
	if err := once(ratelimit.WithDrawRetry(workflow.RetryPolicy{Attempts: 1})); err == nil {
		t.Fatal("one store error under a draw policy of one try: the Hold passed")
	}
}

// TestWaitIDLimitIsTheCore: Hold refuses, before any draw, an id whose wait
// id would pass the workflow package's limit, and that limit is the core's;
// and an id that ends in the reserved ".wait".
func TestWaitIDLimitIsTheCore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store := &counting{}
	l, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 1})
	take := func(id string) error {
		var got error
		fl := workflow.Define("crm.ids", func(ctx workflow.Ctx, _ int) (int, error) {
			got = ratelimit.Hold(ctx, id, l, "crm", 0)
			return 0, nil
		})
		if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(newStore())); err != nil {
			return err
		}
		return got
	}
	if err := take(strings.Repeat("a", 128-len(".wait"))); err != nil || store.draws.Load() != 1 {
		t.Fatalf("the longest id: %v, %d draws", err, store.draws.Load())
	}
	if err := take(strings.Repeat("a", 129-len(".wait"))); !errors.Is(err, workflow.ErrMisuse) || !workflow.IsPermanent(err) || store.draws.Load() != 1 {
		t.Fatalf("an id one byte too long: %v, %d draws; want a permanent ErrMisuse and no draw", err, store.draws.Load())
	}
	// The reserved suffix: "a.wait" would meet the wait of a Hold named "a".
	if err := take("a.wait"); !errors.Is(err, workflow.ErrMisuse) || !workflow.IsPermanent(err) || store.draws.Load() != 1 {
		t.Fatalf("an id ending in .wait: %v, %d draws; want a permanent ErrMisuse and no draw", err, store.draws.Load())
	}
	// The core's own limit: 128 bytes pass, 129 fail the run.
	noop := act("noop", func(_ context.Context, p int) (int, error) { return p, nil })
	for n, ok := range map[int]bool{128: true, 129: false} {
		fl := workflow.Define("crm.core", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Do(ctx, strings.Repeat("a", n), noop, 1)
		})
		if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(newStore())); (err == nil) != ok {
			t.Fatalf("a core call id of %d bytes: %v; the limit Hold checks is no longer the core's", n, err)
		}
	}
}

// TestHoldIsSaved: a pass that replays a Hold draws nothing from the bucket,
// and both its records say they have no effect to undo.
func TestHoldIsSaved(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clk := clock.NewFake(t0)
	store := &counting{}
	l, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 5, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	var passes atomic.Int32
	fl := workflow.Define("crm.saved", func(ctx workflow.Ctx, _ int) (int, error) {
		passes.Add(1)
		if err := ratelimit.Hold(ctx, "limit", l, "crm", 1); err != nil {
			return 0, err
		}
		if err := workflow.Sleep(ctx, "nap", time.Minute); err != nil {
			return 0, err
		}
		return 1, nil
	})
	var k takes
	if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(newStore()), workflow.Clock(clk), k.observe()); err != nil {
		t.Fatal(err)
	}
	if passes.Load() < 2 || store.draws.Load() != 1 {
		t.Fatalf("%d passes drew %d times from the bucket; want one draw over at least two passes", passes.Load(), store.draws.Load())
	}
	if len(k.due) != 1 || len(k.snoozes) != 1 || k.effect != 0 {
		t.Fatalf("draws %v, waits %v, %d with an effect: want one of each, saved with no effect", k.due, k.snoozes, k.effect)
	}
}

// TestHoldReplayAfterALoweredCapacity: a run that drew a cost the bucket held
// replays its saved draw after the Capacity is lowered below that cost.
func TestHoldReplayAfterALoweredCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clk := clock.NewFake(t0)
	big, _ := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 5, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	small, _ := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	var cur atomic.Pointer[ratelimit.Limit]
	cur.Store(big)
	fl := workflow.Define("crm.lowered", func(ctx workflow.Ctx, _ int) (int, error) {
		if err := ratelimit.Hold(ctx, "limit", cur.Load(), "crm", 5); err != nil {
			return 0, err
		}
		cur.Store(small) // the app redeploys with a lower Capacity
		if err := workflow.Sleep(ctx, "nap", time.Minute); err != nil {
			return 0, err
		}
		return 1, nil
	})
	if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(newStore()), workflow.Clock(clk)); err != nil {
		t.Fatalf("the replay after a lowered Capacity: %v", err)
	}
}

// TestHoldInARehearsal: a dry run passes a Hold without drawing from the
// bucket or waiting, even on a full one.
func TestHoldInARehearsal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clk := clock.NewFake(t0)
	store := &counting{}
	l, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	if err := l.Observe(ctx, "crm", 1); err != nil {
		t.Fatal(err)
	}
	fl := workflow.Define("crm.dry", func(ctx workflow.Ctx, _ int) (int, error) {
		return 1, ratelimit.Hold(ctx, "limit", l, "crm", 1)
	})
	if _, err := workflow.RunInline(ctx, fl, 0, workflow.DryRun(), workflow.Clock(clk)); err != nil {
		t.Fatalf("a rehearsal: %v", err)
	}
	if n, waited := store.draws.Load(), clk.Now().Sub(t0); n != 0 || waited != 0 {
		t.Fatalf("a rehearsal drew %d times and waited %v; want neither", n, waited)
	}
}

// TestHoldRefusesWhatCanNeverFit: a cost that is never valid fails before any
// call; one above Capacity fails the draw at once, drawing nothing.
func TestHoldRefusesWhatCanNeverFit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store := &counting{}
	l, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1})
	for _, c := range []struct {
		cost  float64
		saved int
	}{{-1, 0}, {math.NaN(), 0}, {math.Inf(1), 0}, {3, 1}} {
		var got error
		saved := 0
		fl := workflow.Define("crm.big", func(ctx workflow.Ctx, _ int) (int, error) {
			got = ratelimit.Hold(ctx, "limit", l, "crm", c.cost)
			return 0, nil
		})
		watch := workflow.Observe(func(o workflow.Observed) {
			if o.Record.Action == "ratelimit.take" && o.Record.Status == journal.StatusFailed {
				saved++
			}
		})
		if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(newStore()), watch); err != nil {
			t.Fatalf("cost %v: the run failed: %v", c.cost, err)
		}
		if !errors.Is(got, workflow.ErrMisuse) || !workflow.IsPermanent(got) || saved != c.saved || store.draws.Load() != 0 {
			t.Fatalf("cost %v: err %v, %d failed draws saved, %d draws; want a permanent ErrMisuse, %d saved, no draw", c.cost, got, saved, store.draws.Load(), c.saved)
		}
	}
}

// Reserve queues past Capacity: each reservation waits for the one before.
func TestMemoryBucketsReserve(t *testing.T) {
	ctx := context.Background()
	spec := ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1}
	var m ratelimit.MemoryBuckets
	for i, want := range []time.Duration{0, 0, time.Second, 2 * time.Second, 3 * time.Second} {
		if w, err := m.Reserve(ctx, "k", spec, 1, t0); err != nil || w != want {
			t.Fatalf("reserve %d: wait %v, err %v; want %v", i, w, err, want)
		}
	}
	// A plain Take sees the queue: no room until it drains.
	if w, _ := m.Take(ctx, "k", spec, 1, t0.Add(2*time.Second)); w != 2*time.Second {
		t.Fatalf("take behind three queued units: wait %v, want 2s", w)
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

// TestObserveKeepsPendingReservations: a reading below the level never frees
// a slot already promised. 50 reservations on Capacity 40 leaking 2/s put the
// 50th slot at +5s; after the upstream reports 1, the 51st is still due after
// it, at +5.5s, not at once ahead of the 10 queued calls.
func TestObserveKeepsPendingReservations(t *testing.T) {
	ctx := context.Background()
	spec := ratelimit.BucketSpec{Capacity: 40, LeakPerSecond: 2}
	var m ratelimit.MemoryBuckets
	var last time.Duration
	for range 50 {
		w, err := m.Reserve(ctx, "shop", spec, 1, t0)
		if err != nil {
			t.Fatal(err)
		}
		last = w
	}
	if last != 5*time.Second {
		t.Fatalf("the 50th slot is due in %v, want 5s", last)
	}
	if err := m.Observe(ctx, "shop", spec, 1, t0); err != nil {
		t.Fatal(err)
	}
	if w, _ := m.Reserve(ctx, "shop", spec, 1, t0); w != 5500*time.Millisecond {
		t.Fatalf("after a low reading the 51st slot is due in %v, want 5.5s (behind the queued 50)", w)
	}
	// A higher reading still raises the level.
	var up ratelimit.MemoryBuckets
	if err := up.Observe(ctx, "shop", spec, 40, t0); err != nil {
		t.Fatal(err)
	}
	if w, _ := up.Reserve(ctx, "shop", spec, 1, t0); w != 500*time.Millisecond {
		t.Fatalf("after a full reading: wait %v, want 500ms", w)
	}
}

// TestHoldCoversOnePass: a reset from the limited call keeps Hold's saved draw
// and draws nothing again, while TakeOrSnooze inside the action draws on each
// try, the reset's included.
func TestHoldCoversOnePass(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, inside := range []bool{false, true} {
		store := &counting{}
		l, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 5, LeakPerSecond: 1})
		var calls atomic.Int32
		call := act("crm.get", func(ctx context.Context, in int) (int, error) {
			if inside {
				if err := l.TakeOrSnooze(ctx, "crm", 1); err != nil {
					return 0, err
				}
			}
			calls.Add(1)
			return in, nil
		})
		fl := workflow.Define("crm.pass", func(ctx workflow.Ctx, _ int) (int, error) {
			if !inside {
				if err := ratelimit.Hold(ctx, "limit", l, "crm", 1); err != nil {
					return 0, err
				}
			}
			return workflow.Do(ctx, "get", call, 1)
		})
		st := newStore()
		if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(st), workflow.RunIDOf("r")); err != nil {
			t.Fatal(err)
		}
		if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom("get#0")); err != nil {
			t.Fatalf("the reset: %v", err)
		}
		want := int32(1) // Hold: the reset keeps the saved draw
		if inside {
			want = 2 // TakeOrSnooze: every try draws
		}
		if calls.Load() != 2 || store.draws.Load()+countTakes(store) != want {
			t.Fatalf("inside %v: %d calls, %d draws; want 2 calls and %d draws", inside, calls.Load(), store.draws.Load()+countTakes(store), want)
		}
	}
}

// countTakes is how many TakeOrSnooze draws reached the store.
func countTakes(c *counting) int32 { return c.takes.Load() }

// TestHoldCostAboveCapacityIsSaved: a cost the bucket can never hold fails the
// draw once, drawing nothing, and the replay returns the same saved failure;
// a draw saved earlier replays its result after Capacity is lowered.
func TestHoldCostAboveCapacityIsSaved(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clk := clock.NewFake(t0)
	store := &counting{}
	big, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 5, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	small, _ := ratelimit.New(store, ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	var cur atomic.Pointer[ratelimit.Limit]
	cur.Store(big)
	var mu sync.Mutex
	var got []string
	fl := workflow.Define("crm.over", func(ctx workflow.Ctx, _ int) (int, error) {
		if err := ratelimit.Hold(ctx, "early", cur.Load(), "crm", 4); err != nil {
			return 0, err // the earlier draw, made under Capacity 5
		}
		cur.Store(small)
		err := ratelimit.Hold(ctx, "over", cur.Load(), "crm", 3)
		if !errors.Is(err, workflow.ErrMisuse) || !workflow.IsPermanent(err) {
			return 0, fmt.Errorf("cost 3 on Capacity 2: %v, want a permanent ErrMisuse", err)
		}
		mu.Lock()
		got = append(got, err.Error())
		mu.Unlock()
		return 0, workflow.Sleep(ctx, "nap", time.Minute) // a second pass replays both
	})
	failed := 0
	watch := workflow.Observe(func(o workflow.Observed) {
		if o.Record.Action == "ratelimit.take" && o.Record.Status == journal.StatusFailed {
			mu.Lock()
			failed++
			mu.Unlock()
		}
	})
	if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(newStore()), workflow.Clock(clk), watch); err != nil {
		t.Fatalf("the run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) < 2 || failed != 1 || store.draws.Load() != 1 {
		t.Fatalf("%d passes saw the refusal, %d failed draws saved, %d draws; want at least 2 passes, 1 saved failure, 1 draw (the early one)", len(got), failed, store.draws.Load())
	}
	for _, e := range got[1:] {
		if e != got[0] {
			t.Fatalf("the replay returned %q, the first pass %q", e, got[0])
		}
	}
}

// A run that waits in a Hold goes on with a later release, which reads what
// this one saved.
func TestWhatAHoldSaves(t *testing.T) {
	ctx := context.Background()
	clk, store := clock.NewFake(t0), newStore()
	l, _ := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 5, LeakPerSecond: 1}, ratelimit.WithClock(clk))
	fl := workflow.Define("crm.saved", func(ctx workflow.Ctx, _ int) (int, error) { return 1, ratelimit.Hold(ctx, "limit", l, "crm", 2) })
	if _, err := workflow.RunInline(ctx, fl, 0, workflow.Store(store), workflow.RunIDOf("r"), workflow.Clock(clk)); err != nil {
		t.Fatal(err)
	}
	v, err := store.View(ctx, "r")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range v.Records {
		in := r.Input
		if in == nil {
			in = v.Inputs[r.Key]
		}
		got = append(got, r.Key+" "+r.Action+" "+strings.ReplaceAll(string(in), " ", ""))
	}
	if want := []string{
		`limit#0 ratelimit.take {"cost":2,"key":"crm"}`,
		`limit.wait#0 ratelimit.wait {"due":"2026-03-29T01:30:00Z"}`,
	}; !slices.Equal(got, want) {
		t.Fatalf("saved %q, want %q", got, want)
	}
}

// A key that a store in a database could not keep is refused before any store sees it, and
// by Hold before any call is saved.
func TestAKeyThatIsNoTextIsRefused(t *testing.T) {
	l, err := ratelimit.New(nil, ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"tenant\x00eu", "tenant\xff"} {
		_, try := l.TryTake(t.Context(), key, 1)
		fl := workflow.Define("hold-key", func(ctx workflow.Ctx, _ int) (int, error) {
			return 0, ratelimit.Hold(ctx, "limit", l, key, 1)
		})
		_, hold := workflow.RunInline(t.Context(), fl, 1)
		for what, err := range map[string]error{"TryTake": try, "Take": l.Take(t.Context(), key, 1), "Observe": l.Observe(t.Context(), key, 1), "Hold": hold} {
			if !errors.Is(err, workflow.ErrMisuse) {
				t.Errorf("%s with key %q: %v, want ErrMisuse", what, key, err)
			}
		}
	}
}

// TestANilOptionIsPassedOver: an app may give the nil it has for an option it does not use.
func TestANilOptionIsPassedOver(t *testing.T) {
	if _, err := ratelimit.New(new(ratelimit.MemoryBuckets), ratelimit.BucketSpec{Capacity: 1, LeakPerSecond: 1}, nil); err != nil {
		t.Fatal(err)
	}
}
