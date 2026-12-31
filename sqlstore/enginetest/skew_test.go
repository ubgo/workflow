package enginetest_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// The clock-skew cases of design 13.5: two workers whose wall clocks differ
// by two minutes share one database. Leases and schedule ticks are judged
// on the database's clock, so neither worker's clock decides them.

// skewed is the wall clock of a machine set off by d. Its timers are real.
type skewed struct{ d time.Duration }

func (c skewed) Now() time.Time                       { return time.Now().Add(c.d) }
func (c skewed) NewTimer(d time.Duration) clock.Timer { return clock.Real{}.NewTimer(d) }

const skewLease = 3 * time.Second

// skewWorker is one worker process: its own pool on the shared database
// and its own clock.
type skewWorker struct {
	be  *watched
	eng *engine.Engine
	w   *engine.Worker
}

// watched records the runs a worker's claims took, with the database's
// time just after, and can lose the database after its first claim: every
// renewal fails and no claim takes anything more.
type watched struct {
	*sqlstore.Backend
	mu       sync.Mutex
	claims   map[journal.RunID][]time.Time // the database's time after each claim of the run
	leaseEnd map[journal.RunID]time.Time   // the lease end of the last claim
	noRenew  atomic.Bool
	renewed  renewals
	told     *bell // of each claim that took a run, and each good renewal
}

// renewals are a worker's good renewals so far, on the process's monotonic clock.
type renewals struct {
	good    int
	sent    time.Time     // when the last one was sent, or the claim before any
	slowest time.Duration // the longest round trip
	taken   time.Time     // when the last claim that took a run came back
}

func (b *watched) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if b.noRenew.Load() && b.took() {
		return nil, nil, nil // out of reach: after its one claim it takes nothing more
	}
	sent := time.Now()
	out, cs, err := b.Backend.Claim(ctx, req)
	if len(out) == 0 {
		return out, cs, err
	}
	back := time.Now()
	now, nerr := b.Backend.Now(ctx)
	defer b.told.ring()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.renewed.sent, b.renewed.taken = sent, back
	for _, c := range out {
		if nerr == nil {
			b.claims[c.Row.ID] = append(b.claims[c.Row.ID], now)
		}
		b.leaseEnd[c.Row.ID] = c.Row.LeaseEnd
	}
	return out, cs, err
}

func (b *watched) Renew(ctx context.Context, run journal.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if b.noRenew.Load() {
		return false, errors.New("the database is out of reach")
	}
	sent := time.Now()
	cancel, err := b.Backend.Renew(ctx, run, l, d)
	defer b.told.ring()
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil {
		b.renewed.good, b.renewed.sent, b.renewed.slowest = b.renewed.good+1, sent, max(b.renewed.slowest, time.Since(sent))
	}
	return cancel, err
}

func (b *watched) renewals() renewals {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.renewed
}

func (b *watched) took() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.leaseEnd) > 0
}

func (b *watched) claimed(run journal.RunID) ([]time.Time, time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]time.Time(nil), b.claims[run]...), b.leaseEnd[run]
}

func newSkewWorker(t *testing.T, e enginetest.Engine, loc string, off time.Duration, flows ...workflow.Definition) *skewWorker {
	return newClockWorker(t, e.Open(t, loc), flows, engine.Clock(skewed{off}), engine.Lease(skewLease), engine.Node("skew"+off.String()))
}

// newClockWorker is a worker on a store whose claims and renewals are recorded.
func newClockWorker(t *testing.T, s *sqlstore.Store, flows []workflow.Definition, opts ...engine.Option) *skewWorker {
	be := &watched{Backend: s.Backend(), claims: map[journal.RunID][]time.Time{}, leaseEnd: map[journal.RunID]time.Time{}, told: &bell{}}
	eng := engine.New(be, append([]engine.Option{engine.Poll(20 * time.Millisecond)}, opts...)...)
	w := eng.Worker()
	if err := w.Register(flows...); err != nil {
		t.Fatal(err)
	}
	return &skewWorker{be: be, eng: eng, w: w}
}

func (s *skewWorker) start(t *testing.T, ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- s.w.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
}

// TestClockSkew: a worker two minutes ahead never takes a run whose lease
// the other renews; when the holder can no longer renew, it stops its pass
// itself, and the other takes the run only after the lease ended by the
// database's clock; schedule ticks fire once each at the database's time.
func TestClockSkew(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out real leases; not in -short")
	}
	each(t, func(t *testing.T, e enginetest.Engine) {
		t.Run("a renewed lease holds", func(t *testing.T) { skewHolds(t, e) })
		t.Run("a lost holder fences itself first", func(t *testing.T) { skewFence(t, e) })
		t.Run("ticks fire once", func(t *testing.T) { skewTicks(t, e) })
	})
}

func skewHolds(t *testing.T, e enginetest.Engine) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var runs atomic.Int32
	started := make(chan struct{}, 2)
	hold := workflow.Define("skew-hold", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "hold", func(ctx context.Context) (string, error) {
			runs.Add(1)
			started <- struct{}{}
			select { // three leases: A renews about nine times
			case <-time.After(3 * skewLease):
			case <-ctx.Done():
				return "", ctx.Err()
			}
			return "held", nil
		})
	})
	loc := e.Loc(t)
	a := newSkewWorker(t, e, loc, -time.Minute, hold)
	b := newSkewWorker(t, e, loc, time.Minute, hold)
	a.start(t, ctx)
	h, err := hold.Start(ctx, a.eng, "x")
	if err != nil {
		t.Fatal(err)
	}
	<-started
	b.start(t, ctx)
	out, err := h.Result(ctx)
	if err != nil || out != "held" {
		t.Fatalf("%q %v", out, err)
	}
	if n := runs.Load(); n != 1 {
		t.Fatalf("the action ran %d times: the worker ahead took a live lease", n)
	}
	if c, _ := b.be.claimed(h.Ref().ID); len(c) != 0 {
		t.Fatalf("the worker ahead claimed the run %d times", len(c))
	}
}

func skewFence(t *testing.T, e enginetest.Engine) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var (
		runs     atomic.Int32
		mu       sync.Mutex
		fencedAt time.Time // when A's action saw its ctx end, on this process's monotonic clock
	)
	started := make(chan struct{}, 2)
	hold := workflow.Define("skew-fence", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "hold", func(ctx context.Context) (string, error) {
			if runs.Add(1) > 1 {
				return "taken over", nil
			}
			started <- struct{}{}
			select {
			case <-ctx.Done():
				mu.Lock()
				fencedAt = time.Now()
				mu.Unlock()
				return "", ctx.Err()
			case <-time.After(10 * skewLease):
				return "", errors.New("the holder was never fenced")
			}
		})
	})
	loc := e.Loc(t)
	a := newSkewWorker(t, e, loc, time.Minute, hold) // the holder is ahead: by its clock the lease ends soonest
	b := newSkewWorker(t, e, loc, -time.Minute, hold)
	a.be.noRenew.Store(true)
	a.start(t, ctx)
	h, err := hold.Start(ctx, a.eng, "x")
	if err != nil {
		t.Fatal(err)
	}
	<-started
	b.start(t, ctx)
	out, err := h.Result(ctx)
	if err != nil || out != "taken over" {
		t.Fatalf("%q %v", out, err)
	}
	_, end := a.be.claimed(h.Ref().ID)
	got, _ := b.be.claimed(h.Ref().ID)
	if len(got) == 0 {
		t.Fatal("B never claimed the run")
	}
	if got[0].Before(end) {
		t.Fatalf("B took the run at %s by the database's clock, before A's lease ended at %s", got[0], end)
	}
	takenAt := b.be.renewals().taken // on this process's monotonic clock
	mu.Lock()
	defer mu.Unlock()
	if fencedAt.IsZero() || !fencedAt.Before(takenAt) {
		t.Fatalf("A stopped its pass at %v, B took the run at %v: A must stop first", fencedAt, takenAt)
	}
	if n := runs.Load(); n != 2 {
		t.Fatalf("the action ran %d times, want 2 (A's cut short, then B's)", n)
	}
}

func skewTicks(t *testing.T, e enginetest.Engine) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	tick := workflow.Define("skew-tick", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Info(ctx).Tick.Format(time.RFC3339Nano), nil
	})
	sched := workflow.Schedule(tick, "every-second", cron.Spec{Expr: "@every 1s"}, "x", workflow.Misfire(workflow.Skip, 0))
	loc := e.Loc(t)
	a := newSkewWorker(t, e, loc, -time.Minute, tick)
	b := newSkewWorker(t, e, loc, time.Minute, tick)
	for _, w := range []*skewWorker{a, b} {
		if err := w.w.Schedule(sched); err != nil {
			t.Fatal(err)
		}
	}
	began := time.Now()
	a.start(t, ctx)
	b.start(t, ctx)
	// Each tick fired is a run carrying the tick: count the runs by tick.
	s := e.Open(t, loc)
	until(t, ctx, "five ticks to fire", func() bool {
		var n int
		err := s.DB().QueryRowContext(ctx, "SELECT COUNT(DISTINCT tick) FROM "+tableName(e, loc, "runs")+" WHERE flow = 'skew-tick'").Scan(&n)
		return err == nil && n >= 5
	})
	ended := time.Now()
	cancel()
	rows, err := s.DB().QueryContext(context.Background(), "SELECT tick, COUNT(*) FROM "+tableName(e, loc, "runs")+" WHERE flow = 'skew-tick' GROUP BY tick")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var ns, c int64
		if err := rows.Scan(&ns, &c); err != nil {
			t.Fatal(err)
		}
		at := time.Unix(0, ns)
		if c != 1 {
			t.Errorf("tick %s started %d runs", at, c)
		}
		if at.Before(began.Add(-2*time.Second)) || at.After(ended.Add(2*time.Second)) {
			t.Errorf("tick %s is outside the real time of the test (%s to %s): a worker's own clock decided it", at, began, ended)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

// tableName is a store table's name for a raw read.
func tableName(e enginetest.Engine, loc, table string) string {
	if e.Name == "postgres" {
		return loc + table
	}
	return sqlstore.DefaultTablePrefix + table
}
