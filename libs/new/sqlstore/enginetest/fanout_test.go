package enginetest_test

import (
	"context"
	"errors"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// timed records how long each Settle of a child run takes, and each Renew:
// a renewal that waits for a connection behind the settles is how a lease
// would run out under a live pass.
type timed struct {
	*sqlstore.Backend
	gate     *atomic.Bool // set once every child runs: only settles after it count
	told     *bell        // of each settle
	mu       sync.Mutex
	settles  []time.Duration
	perRun   map[workflow.RunID]int // the counted settles by run
	renewals []time.Duration
	first    time.Time // the first counted settle's start
	last     time.Time // the last counted settle's end
}

func (b *timed) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	start := time.Now()
	cs, err := b.Backend.Settle(ctx, l, s)
	defer b.told.ring()
	if b.gate.Load() {
		b.settled(s.Run, start, time.Now())
	}
	return cs, err
}

// settled counts a settle of run.
func (b *timed) settled(run workflow.RunID, start, end time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.settles = append(b.settles, end.Sub(start))
	b.perRun[run]++
	if b.first.IsZero() || start.Before(b.first) {
		b.first = start
	}
	if end.After(b.last) {
		b.last = end
	}
}

func (b *timed) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	start := time.Now()
	c, err := b.Backend.Renew(ctx, run, l, d)
	if b.gate.Load() {
		b.mu.Lock()
		b.renewals = append(b.renewals, time.Since(start))
		b.mu.Unlock()
	}
	return c, err
}

// fanOut is a parent with n children, each of which holds its pass until all
// of them run, and the workers that run them.
type fanOut struct {
	n           int
	kid, parent workflow.Flow[int, int]
	running     atomic.Int64  // how often a child's call ran
	allRun      chan struct{} // closed once every child runs
	gate        atomic.Bool   // set just before
	told        bell          // of each settle
	backs       []*timed      // a worker's each
	stores      []*sqlstore.Store
}

func newFanOut(n int) *fanOut {
	f := &fanOut{n: n, allRun: make(chan struct{})}
	f.kid = workflow.Define("fan-kid", func(ctx workflow.Ctx, i int) (int, error) {
		return workflow.Run(ctx, "work", func(ctx context.Context) (int, error) {
			if err := f.waitForAll(ctx); err != nil {
				return 0, err
			}
			return i, nil
		})
	})
	f.parent = workflow.Define("fan-parent", func(ctx workflow.Ctx, n int) (int, error) {
		g, err := workflow.Spawn(ctx, "kids", f.kid, firstInts(n))
		if err != nil {
			return 0, err
		}
		res, err := workflow.Wait(ctx, "all", g.Done())
		if err != nil {
			return 0, err
		}
		seen := make(map[int]bool, len(res.Children))
		for _, c := range res.Children {
			if c.Status != workflow.StatusDone || c.Out != c.Index || seen[c.Index] {
				return 0, errors.New("child " + strconv.Itoa(c.Index) + " ended " + string(c.Status) + " or twice")
			}
			seen[c.Index] = true
		}
		return len(seen), nil
	})
	return f
}

// firstInts are 0 to n-1, the inputs of n children.
func firstInts(n int) []int {
	ins := make([]int, n)
	for i := range ins {
		ins[i] = i
	}
	return ins
}

// waitForAll holds a child's pass until all n run.
func (f *fanOut) waitForAll(ctx context.Context) error {
	if f.running.Add(1) == int64(f.n) { // one call only is the n-th
		f.gate.Store(true)
		close(f.allRun)
	}
	select {
	case <-f.allRun:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// startWorkers starts n workers, each on a store of its own, and returns the
// first one's engine.
func (f *fanOut) startWorkers(
	t *testing.T, ctx context.Context, e enginetest.Engine, loc string, n int, lease time.Duration,
) *engine.Engine {
	t.Helper()
	var first *engine.Engine
	for i := range n {
		s := e.Open(t, loc)
		s.DB().SetMaxOpenConns(20) // four workers stay under Postgres' default of 100 connections
		s.DB().SetMaxIdleConns(20)
		b := &timed{Backend: s.Backend(), gate: &f.gate, told: &f.told, perRun: map[workflow.RunID]int{}}
		f.backs, f.stores = append(f.backs, b), append(f.stores, s)
		eng := engine.New(b, engine.Lease(lease), engine.Poll(20*time.Millisecond), engine.Node("fan"+strconv.Itoa(i)))
		if first == nil {
			first = eng
		}
		w := eng.Worker(engine.Slots(f.n/n + 100))
		if err := w.Register(f.parent, f.kid); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
	}
	return first
}

// startFlat starts the n children as runs of their own, from eight goroutines.
func (f *fanOut) startFlat(t *testing.T, ctx context.Context, eng *engine.Engine) {
	const starters = 8
	var wg sync.WaitGroup
	for p := range starters {
		wg.Go(func() {
			for i := p; i < f.n; i += starters {
				if _, err := f.kid.Start(ctx, eng, i); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// checkOneDone fails unless the parent's history holds one Done record.
func (f *fanOut) checkOneDone(t *testing.T, ctx context.Context, parent workflow.RunID) {
	t.Helper()
	snap, err := f.backs[0].Snapshot(ctx, parent)
	if err != nil {
		t.Fatal(err)
	}
	dones := 0
	for _, r := range snap.Records {
		if strings.HasPrefix(r.ID, "~group/") {
			dones++
		}
	}
	if dones != 1 {
		t.Fatalf("the parent's history holds %d Done records, want 1", dones)
	}
}

// checkEachOnce fails unless each child ran once and settled once.
func (f *fanOut) checkEachOnce(t *testing.T, parent workflow.RunID) {
	t.Helper()
	if got := f.running.Load(); got != int64(f.n) {
		t.Fatalf("the children's call ran %d times, want %d: a child ran again", got, f.n)
	}
	perRun := map[workflow.RunID]int{}
	for _, b := range f.backs {
		b.mu.Lock()
		for run, c := range b.perRun {
			perRun[run] += c
		}
		b.mu.Unlock()
	}
	// The parent's end, and its wait for the group when the last children began
	// before the pass that made them was over.
	if c := perRun[parent]; c < 1 || c > 2 {
		t.Errorf("the parent settled %d times, want 1 or 2", c)
	}
	delete(perRun, parent)
	for run, c := range perRun {
		if c != 1 {
			t.Errorf("child %s settled %d times, want once", run, c)
		}
	}
	if len(perRun) != f.n {
		t.Errorf("%d children settled, want %d", len(perRun), f.n)
	}
}

// TestMeasureFanOutSettles measures a wide fan-out and checks what it
// promises: a parent spawns N children (WFTEST_FANOUT_N, 10,000 by
// default), which all end at once. Every end reaches the group once, Done is
// sent once, each child runs and settles once, and no settle runs past its
// lease; the rate is logged, not judged: one group's ends commit one at a time.
// Postgres only; it runs with WFTEST_MEASURE set.
func TestMeasureFanOutSettles(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	dsn := enginetest.PostgresDSN(t)
	n := 10000
	if v, err := strconv.Atoi(os.Getenv("WFTEST_FANOUT_N")); err == nil {
		n = v
	}
	lease := time.Minute
	if d, err := time.ParseDuration(os.Getenv("WFTEST_FANOUT_LEASE")); err == nil {
		lease = d // a shorter lease, to see the test catch a settle past it
	}
	e := enginetest.Postgres(dsn)
	loc := e.Loc(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	f := newFanOut(n)
	eng := f.startWorkers(t, ctx, e, loc, 4, lease)
	began := time.Now()
	if os.Getenv("WFTEST_FANOUT_FLAT") != "" {
		// A comparison, not the criterion: n runs of their own with no
		// parent, so no settle waits on a group's lock; what this measures
		// is how fast the store settles n runs that end at once.
		f.startFlat(t, ctx, eng)
		f.told.until(t, ctx, "every run to settle", func() bool { return settleCount(f.backs) >= n })
		reportSettles(t, n, "runs of their own", began, f.backs)
		return
	}
	h, err := f.parent.Start(ctx, eng, n)
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.Result(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got != n {
		t.Fatalf("the parent saw %d children end, want %d", got, n)
	}
	f.checkOneDone(t, ctx, h.Ref().ID)
	slowest := reportSettles(t, n, "children", began, f.backs)
	reportWaits(t, e, loc, f.backs, f.stores)
	f.checkEachOnce(t, h.Ref().ID)
	if slowest >= lease {
		t.Fatalf("the slowest settle took %s, past the lease of %s", slowest, lease)
	}
}

// settleCount is the number of settles counted after the gate.
func settleCount(backs []*timed) int {
	c := 0
	for _, b := range backs {
		b.mu.Lock()
		c += len(b.settles)
		b.mu.Unlock()
	}
	return c
}

// reportSettles logs the settle times counted after the gate and returns the
// slowest.
func reportSettles(t *testing.T, n int, what string, began time.Time, backs []*timed) time.Duration {
	t.Helper()
	var all []time.Duration
	var from, to time.Time
	for _, b := range backs {
		all = append(all, b.settles...)
		if from.IsZero() || (!b.first.IsZero() && b.first.Before(from)) {
			from = b.first
		}
		if b.last.After(to) {
			to = b.last
		}
	}
	slices.Sort(all)
	if len(all) < n {
		t.Fatalf("%d settles counted, want at least %d", len(all), n)
	}
	q := func(p float64) time.Duration { return all[int(p*float64(len(all)-1))] }
	t.Logf("%d %s: whole run %s; %d settles from the gate over %s; settle p50 %s, p99 %s, slowest %s",
		n, what, time.Since(began).Round(time.Millisecond), len(all), to.Sub(from).Round(time.Millisecond),
		q(0.5).Round(time.Microsecond), q(0.99).Round(time.Microsecond), all[len(all)-1].Round(time.Microsecond))
	return all[len(all)-1]
}

// reportWaits logs what the ends waited on: the renewals counted after the
// gate, the waits for a pool connection, and the reads of the whole runs
// table (none is expected to grow with the children).
func reportWaits(t *testing.T, e enginetest.Engine, loc string, backs []*timed, stores []*sqlstore.Store) {
	t.Helper()
	var renew []time.Duration
	var waits int64
	var waited time.Duration
	for i, b := range backs {
		b.mu.Lock()
		renew = append(renew, b.renewals...)
		b.mu.Unlock()
		st := stores[i].DB().Stats()
		waits, waited = waits+st.WaitCount, waited+st.WaitDuration
	}
	slices.Sort(renew)
	if len(renew) == 0 {
		renew = []time.Duration{0}
	}
	var scans int64
	q := "SELECT COALESCE(SUM(seq_scan), 0) FROM pg_stat_user_tables WHERE relname = '" + e.Table(loc, "runs") + "'"
	if err := stores[0].DB().QueryRow(q).Scan(&scans); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d renewals p50 %s, slowest %s; %d waits for a connection, %s together; %d reads of the whole runs table",
		len(renew), renew[len(renew)/2].Round(time.Millisecond), renew[len(renew)-1].Round(time.Millisecond),
		waits, waited.Round(time.Second), scans)
}
