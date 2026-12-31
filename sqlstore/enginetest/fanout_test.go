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
	gate  *atomic.Bool // set once every child runs: only settles after it count
	told  *bell        // of each settle
	mu    sync.Mutex
	took  []time.Duration
	times map[workflow.RunID]int // the counted settles by run
	renew []time.Duration
	first time.Time // the first counted settle's start
	last  time.Time // the last counted settle's end
}

func (b *timed) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	start := time.Now()
	cs, err := b.Backend.Settle(ctx, l, s)
	defer b.told.ring()
	if b.gate.Load() {
		end := time.Now()
		b.mu.Lock()
		b.took = append(b.took, end.Sub(start))
		if b.times == nil {
			b.times = map[workflow.RunID]int{}
		}
		b.times[s.Run]++
		if b.first.IsZero() || start.Before(b.first) {
			b.first = start
		}
		if end.After(b.last) {
			b.last = end
		}
		b.mu.Unlock()
	}
	return cs, err
}

func (b *timed) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	start := time.Now()
	c, err := b.Backend.Renew(ctx, run, l, d)
	if b.gate.Load() {
		b.mu.Lock()
		b.renew = append(b.renew, time.Since(start))
		b.mu.Unlock()
	}
	return c, err
}

// TestMeasureFanOutSettles is the fan-out row of design 13.6 against the pass
// criterion of 6.13: a parent spawns N children (WFTEST_FANOUT_N, 10,000 by
// default); every child holds its pass until all N run, then all end at
// once. Expected: every end reaches the group once, Done is sent exactly
// once, each child runs and settles once, and no settle runs past its
// lease; the rate is logged. Postgres only (the criterion is measured
// there); it runs with WFTEST_MEASURE set.
func TestMeasureFanOutSettles(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip(enginetest.EnvPostgres + " is not set")
	}
	n := 10000
	if v, err := strconv.Atoi(os.Getenv("WFTEST_FANOUT_N")); err == nil {
		n = v
	}
	const workers = 4
	lease := time.Minute
	if d, err := time.ParseDuration(os.Getenv("WFTEST_FANOUT_LEASE")); err == nil {
		lease = d // a shorter lease, to see the test catch a settle past it
	}
	e := enginetest.Postgres(dsn)
	loc := e.Loc(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	var (
		gate    atomic.Bool
		running atomic.Int64
		open    = make(chan struct{})
		once    sync.Once
	)
	kid := workflow.Define("fan-kid", func(ctx workflow.Ctx, i int) (int, error) {
		return workflow.Run(ctx, "work", func(ctx context.Context) (int, error) {
			if running.Add(1) == int64(n) {
				once.Do(func() { gate.Store(true); close(open) })
			}
			select {
			case <-open:
				return i, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
	})
	parent := workflow.Define("fan-parent", func(ctx workflow.Ctx, n int) (int, error) {
		ins := make([]int, n)
		for i := range ins {
			ins[i] = i
		}
		g, err := workflow.Spawn(ctx, "kids", kid, ins)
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

	var told bell
	var backs []*timed
	var stores []*sqlstore.Store
	var first *engine.Engine
	for i := range workers {
		s := e.Open(t, loc)
		s.DB().SetMaxOpenConns(20) // four workers stay under Postgres' default of 100 connections
		s.DB().SetMaxIdleConns(20)
		b := &timed{Backend: s.Backend(), gate: &gate, told: &told}
		backs = append(backs, b)
		stores = append(stores, s)
		eng := engine.New(b, engine.Lease(lease), engine.Poll(20*time.Millisecond), engine.Node("fan"+strconv.Itoa(i)))
		if first == nil {
			first = eng
		}
		w := eng.Worker(engine.Slots(n/workers + 100))
		if err := w.Register(parent, kid); err != nil {
			t.Fatal(err)
		}
		wctx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- w.Start(wctx) }()
		t.Cleanup(func() {
			stop()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		})
	}
	began := time.Now()
	if os.Getenv("WFTEST_FANOUT_FLAT") != "" {
		// A comparison, not the criterion: n runs of their own with no
		// parent, so no settle waits on a group's lock; what this measures
		// is how fast the store settles n runs that end at once.
		var wg sync.WaitGroup
		for p := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := p; i < n; i += 8 {
					if _, err := kid.Start(ctx, first, i); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		wg.Wait()
		told.until(t, ctx, "every run to settle", func() bool { return settleCount(backs) >= n })
		reportSettles(t, n, "runs of their own", began, backs)
		return
	}
	h, err := parent.Start(ctx, first, n)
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
	snap, err := backs[0].Snapshot(ctx, h.Ref().ID)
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
	// The criterion of 6.13: every child ran once and settled once, and no
	// settle ran past its lease. The rate is logged, not judged: one group's
	// ends commit one at a time on its row's lock.
	slowest := reportSettles(t, n, "children", began, backs)
	reportWaits(t, e, loc, backs, stores)
	if got := running.Load(); got != int64(n) {
		t.Fatalf("the children's call ran %d times, want %d: a child ran again", got, n)
	}
	settles := map[workflow.RunID]int{}
	for _, b := range backs {
		b.mu.Lock()
		for run, c := range b.times {
			settles[run] += c
		}
		b.mu.Unlock()
	}
	// The parent's end, and its wait for the group when the last children began
	// before the pass that made them was over.
	if c := settles[h.Ref().ID]; c < 1 || c > 2 {
		t.Errorf("the parent settled %d times, want 1 or 2", c)
	}
	delete(settles, h.Ref().ID)
	for run, c := range settles {
		if c != 1 {
			t.Errorf("child %s settled %d times, want once", run, c)
		}
	}
	if len(settles) != n {
		t.Errorf("%d children settled, want %d", len(settles), n)
	}
	if slowest >= lease {
		t.Fatalf("the slowest settle took %s, past the lease of %s", slowest, lease)
	}
}

// settleCount is the number of settles counted after the gate.
func settleCount(backs []*timed) int {
	c := 0
	for _, b := range backs {
		b.mu.Lock()
		c += len(b.took)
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
		all = append(all, b.took...)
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
		renew = append(renew, b.renew...)
		b.mu.Unlock()
		st := stores[i].DB().Stats()
		waits, waited = waits+st.WaitCount, waited+st.WaitDuration
	}
	slices.Sort(renew)
	if len(renew) == 0 {
		renew = []time.Duration{0}
	}
	var scans int64
	if err := stores[0].DB().QueryRow("SELECT COALESCE(SUM(seq_scan), 0) FROM pg_stat_user_tables WHERE relname = '" + runsTable(e, loc) + "'").Scan(&scans); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d renewals p50 %s, slowest %s; %d waits for a connection, %s together; %d reads of the whole runs table",
		len(renew), renew[len(renew)/2].Round(time.Millisecond), renew[len(renew)-1].Round(time.Millisecond), waits, waited.Round(time.Second), scans)
}
