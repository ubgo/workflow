package enginetest_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// The third case of design 13.5: a worker's wall clock goes back by an hour
// in the middle of a run. Its monotonic clock goes on, as on a real machine,
// so its renewals and its self-fence come when they should.

// steppedClock is a machine's clock whose wall time can be set back. Its
// timers are real.
type steppedClock struct{ back atomic.Int64 } // seconds

func (c *steppedClock) Now() time.Time                       { return wallBack(time.Now(), c.back.Load()) }
func (c *steppedClock) NewTimer(d time.Duration) clock.Timer { return clock.Real{}.NewTimer(d) }

// wallBack is what time.Now gives on a machine whose wall clock was set back:
// the wall time is less, the monotonic reading is not. Time.Add moves both,
// so this takes the seconds from the wall field itself (package time: a flag,
// 33 bits of seconds, 30 bits of nanoseconds).
func wallBack(t time.Time, seconds int64) time.Time {
	*(*uint64)(unsafe.Pointer(&t)) -= uint64(seconds) << 30
	return t
}

// stepBack sets the wall clock back by an hour, and checks that it did that
// and nothing more.
func (c *steppedClock) stepBack(t *testing.T) {
	t.Helper()
	before := time.Now()
	c.back.Store(3600)
	after := c.Now()
	if wall := before.Round(0).Sub(after.Round(0)); wall < 59*time.Minute || wall > time.Hour {
		t.Fatalf("the wall clock went back by %s, want an hour", wall)
	}
	if mono := after.Sub(before); mono < 0 || mono > time.Minute {
		t.Fatalf("the monotonic clock moved by %s with the wall clock", mono)
	}
}

// backLease leaves two seconds between the fence (a third before its end) and
// the moment another worker may take the run.
const backLease = 6 * time.Second

// TestClockGoesBack: with its wall clock an hour back, a worker still renews
// its lease in time, still stops its pass before the lease ends when it
// cannot renew, loses no run and takes none twice, and fires each schedule
// tick once at the database's time.
func TestClockGoesBack(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out real leases; not in -short")
	}
	each(t, func(t *testing.T, e enginetest.Engine) {
		t.Run("a renewed lease holds", func(t *testing.T) { t.Parallel(); backHolds(t, e) })
		t.Run("the fence comes in time", func(t *testing.T) { t.Parallel(); backFence(t, e) })
		t.Run("ticks fire once", func(t *testing.T) { t.Parallel(); backTicks(t, e) })
	})
}

// backWorkers are A, whose clock can be set back, and B on the real clock. On
// Postgres each has a store of its own, as two processes do. On SQLite they
// share one: only there do renewals go before other writes (design 6.5), and
// this test is about clocks, not about who gets the file's one lock.
func backWorkers(t *testing.T, e enginetest.Engine, loc string, flows ...workflow.Definition) (a, b *skewWorker, c *steppedClock) {
	c = &steppedClock{}
	sa := e.Open(t, loc)
	sb := sa
	if e.Name != "sqlite" {
		sb = e.Open(t, loc)
	}
	a = newClockWorker(t, sa, flows, engine.Clock(c), engine.Lease(backLease), engine.Node("back-a"))
	b = newClockWorker(t, sb, flows, engine.Lease(backLease), engine.Node("back-b"))
	return a, b, c
}

// backHolds: A holds one long run over two leases while its clock goes back,
// beside thirty runs that both workers serve and that sleep over the step.
func backHolds(t *testing.T, e enginetest.Engine) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	const short = 30
	var (
		held   atomic.Int32
		slept  atomic.Int32
		calls  [short][2]atomic.Int32
		inHold = make(chan struct{}, 2)
		told   bell
	)
	hold := workflow.Define("back-hold", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "hold", func(ctx context.Context) (string, error) {
			held.Add(1)
			inHold <- struct{}{}
			select {
			case <-time.After(2 * backLease):
				return "held", nil
			case <-ctx.Done():
				return "", context.Cause(ctx)
			}
		})
	})
	nap := workflow.Define("back-nap", func(ctx workflow.Ctx, i int) (int, error) {
		count := func(call int) error {
			_, err := workflow.Run(ctx, "count-"+strconv.Itoa(call), func(context.Context) (int, error) {
				if call == 0 {
					slept.Add(1)
					told.ring()
				}
				return int(calls[i][call].Add(1)), nil
			})
			return err
		}
		if err := count(0); err != nil {
			return 0, err
		}
		if err := workflow.Sleep(ctx, "nap", 2*time.Second); err != nil {
			return 0, err
		}
		return i, count(1)
	})
	a, b, c := backWorkers(t, e, e.Loc(t), hold, nap)
	a.start(t, ctx)
	h, err := hold.Start(ctx, a.eng, "x")
	if err != nil {
		t.Fatal(err)
	}
	<-inHold // A holds it: B does not run yet
	b.start(t, ctx)
	var naps [short]workflow.Handle[int]
	for i := range naps {
		if naps[i], err = nap.Start(ctx, b.eng, i); err != nil {
			t.Fatal(err)
		}
	}
	told.until(t, ctx, "every short run to go to sleep", func() bool { return slept.Load() >= short })
	c.stepBack(t)
	for i, n := range naps {
		if out, err := n.Result(ctx); err != nil || out != i {
			t.Fatalf("short run %d: %d %v", i, out, err)
		}
		if x, y := calls[i][0].Load(), calls[i][1].Load(); x != 1 || y != 1 {
			t.Errorf("short run %d made its calls %d and %d times, want once each", i, x, y)
		}
	}
	if out, err := h.Result(ctx); err != nil || out != "held" {
		t.Fatalf("%q %v", out, err)
	}
	if n := held.Load(); n != 1 {
		t.Errorf("the long call ran %d times: its lease ran out while A lived (%+v)", n, a.be.renewals())
	}
	if got, _ := b.be.claimed(h.Ref().ID); len(got) != 0 {
		t.Errorf("B claimed A's run %d times", len(got))
	}
}

// backFence: A can renew no more, then its clock goes back. It stops its pass
// at the lease less its margin after the last good renewal, on the monotonic
// clock, and B takes the run once A's lease is over.
func backFence(t *testing.T, e enginetest.Engine) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var (
		runs   atomic.Int32
		mu     sync.Mutex
		fenced time.Time
		told   bell
	)
	inHold := make(chan struct{})
	hold := workflow.Define("back-fence", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "hold", func(ctx context.Context) (string, error) {
			if runs.Add(1) > 1 {
				return "taken over", nil
			}
			close(inHold)
			select {
			case <-ctx.Done():
				mu.Lock()
				fenced = time.Now()
				mu.Unlock()
				told.ring()
				return "", ctx.Err()
			case <-time.After(5 * backLease):
				return "", errors.New("the holder was never fenced")
			}
		})
	})
	fencedAt := func() time.Time { mu.Lock(); defer mu.Unlock(); return fenced }
	loc := e.Loc(t)
	a, b, c := backWorkers(t, e, loc, hold)
	a.be.told, b.be.told = &told, &told
	a.start(t, ctx)
	h, err := hold.Start(ctx, a.eng, "x")
	if err != nil {
		t.Fatal(err)
	}
	run := h.Ref().ID
	<-inHold
	b.start(t, ctx)
	told.until(t, ctx, "a renewal", func() bool { return a.be.renewals().good > 0 })
	a.be.noRenew.Store(true)
	c.stepBack(t) // after the last good renewal: a fence kept as a wall time is now an hour away
	told.until(t, ctx, "A to stop its pass", func() bool { return !fencedAt().IsZero() || b.be.took() })
	at := fencedAt()
	if at.IsZero() {
		t.Fatal("B took the run while A's pass was still going on")
	}
	end := leaseEnd(t, ctx, e, loc, run)
	if out, err := h.Result(ctx); err != nil || out != "taken over" {
		t.Fatalf("%q %v", out, err)
	}
	if got, want := at.Sub(a.be.renewals().sent), backLease-backLease/3; got < want-20*time.Millisecond || got > want+fenceSlack {
		t.Errorf("A stopped its pass %s after its last good renewal was sent, want %s", got, want)
	}
	got, _ := b.be.claimed(run)
	if len(got) != 1 || got[0].Before(end) {
		t.Errorf("B claimed the run at %s, want once and after A's lease ended at %s", got, end)
	}
	if n := runs.Load(); n != 2 {
		t.Errorf("the call ran %d times, want 2 (A's cut short, then B's)", n)
	}
}

// backTicks: two workers fire an every-second schedule, A's clock goes back,
// and then A is alone. Every tick from the first to the last has one run.
func backTicks(t *testing.T, e enginetest.Engine) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	tick := workflow.Define("back-tick", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })
	sched := workflow.Schedule(tick, "every-second", cron.Spec{Expr: "@every 1s"}, "x", workflow.Misfire(workflow.FireAll, 0))
	loc := e.Loc(t)
	a, b, c := backWorkers(t, e, loc, tick)
	for _, w := range []*skewWorker{a, b} {
		if err := w.w.Schedule(sched); err != nil {
			t.Fatal(err)
		}
	}
	s := e.Open(t, loc)
	runs := func() (ticks, made []time.Time) {
		rows, err := s.DB().QueryContext(ctx, "SELECT tick, created_at FROM "+runsTable(e, loc)+" WHERE flow = 'back-tick' ORDER BY tick")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var at, by int64
			if err := rows.Scan(&at, &by); err != nil {
				t.Fatal(err)
			}
			ticks, made = append(ticks, time.Unix(0, at)), append(made, time.Unix(0, by))
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return ticks, made
	}
	more := func(what string, n int) {
		have, _ := runs()
		until(t, ctx, what, func() bool { now, _ := runs(); return len(now) >= len(have)+n })
	}
	actx, stopA := context.WithCancel(ctx)
	defer stopA()
	bctx, stopB := context.WithCancel(ctx)
	defer stopB()
	a.start(t, actx)
	b.start(t, bctx)
	more("ticks of both", 2)
	c.stepBack(t)
	more("ticks after the step", 2)
	stopB()
	more("ticks of A alone", 4) // one more than B may have fired since
	stopA()
	ticks, made := runs()
	for i, at := range ticks {
		if i > 0 && at.Sub(ticks[i-1]) != time.Second {
			t.Errorf("tick %s follows tick %s: each second has one", at, ticks[i-1])
		}
		if late := made[i].Sub(at); late < 0 || late > 10*time.Second {
			t.Errorf("tick %s fired at %s by the database's clock", at, made[i])
		}
	}
}
