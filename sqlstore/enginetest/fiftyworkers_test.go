package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// Fifty workers claim one queue of runs, each under two
// limits, 5 per tenant and 20 per shared key. The tenant's is
// ReleaseWhileWaiting, the shared one is the default. A third of the runs back
// off once.
const (
	fiftyWorkers = 50
	tenantCap    = 5
	sharedCap    = 20
	fiftyQueue   = "work"
	// fiftyBackoff is long beside a call, so runs that back off pile up.
	fiftyBackoff = 600 * time.Millisecond
	// On Postgres the fifty workers share ten stores of six connections each, as
	// ten processes of five workers: 60 connections in all, and one for the
	// samples. A SQLite file is one process's, so they share one store.
	fiftyStores = 10
	fiftyConns  = 6
)

// fiftyLoad is how much of the case one engine gets.
type fiftyLoad struct {
	runs int
	// The keys. Too many for the runs an engine ends in a second, and no key is
	// ever full of runs that back off.
	tenants, shared int
	backoff         time.Duration
	stores          int
	slots           int           // of each worker: more in all than the shared keys give, so the caps hold runs back
	poll            time.Duration // SQLite writes one thing at a time: fifty workers that ask often take all of it
}

// loadOf is 10,000 runs, which take minutes, under WFTEST_MEASURE
// (task test:measure), and otherwise what a loaded machine does in half a
// minute, on SQLite with the race detector the slowest.
func loadOf(e enginetest.Engine) fiftyLoad {
	l := fiftyLoad{runs: 1_000, tenants: 20, shared: 7, stores: fiftyStores, slots: 4, poll: 100 * time.Millisecond}
	if e.Name == "sqlite" {
		l = fiftyLoad{runs: 300, tenants: 6, shared: 2, stores: 1, slots: 1, poll: 500 * time.Millisecond}
	}
	l.backoff = fiftyBackoff
	if os.Getenv(envMeasure) != "" {
		l.runs, l.tenants, l.shared = 10_000, 40, 7
		if e.Name == "sqlite" {
			// it ends some 50 a second: a tenant needs a longer backoff to fill
			l.tenants, l.shared, l.backoff = 12, 4, 3*time.Second
		}
	}
	return l
}

// slotCount is what the calls themselves see of one key's runs.
type slotCount struct{ running, backing int }

// slotBook counts the runs of each key from inside their calls: in a call,
// and between a failed try and the next one.
type slotBook struct {
	mu      sync.Mutex
	tenants []slotCount // run i is of tenant i % len(tenants)
	shared  []slotCount

	overTenant, overShared int // times a cap was passed
	freed                  int // a tenant's run began while its cap was full of runs, some of them backing off

	tries, done []int
}

func (b *slotBook) keys(i int) (tenant, shared *slotCount) {
	return &b.tenants[i%len(b.tenants)], &b.shared[i%len(b.shared)]
}

// begin counts a try of run i that starts.
func (b *slotBook) begin(i int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, s := b.keys(i)
	if b.tries[i] > 0 {
		t.backing--
		s.backing--
	} else if t.running+t.backing >= tenantCap && t.backing > 0 {
		b.freed++
	}
	b.tries[i]++
	t.running++
	s.running++
	if t.running > tenantCap {
		b.overTenant++
	}
	if s.running+s.backing > sharedCap { // a run that backs off keeps this slot
		b.overShared++
	}
}

// end counts a try of run i that ends: done, or backing off.
func (b *slotBook) end(i int, done bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, s := b.keys(i)
	t.running--
	s.running--
	if done {
		b.done[i]++
		return
	}
	t.backing++
	s.backing++
}

// TestFiftyWorkers: no key is ever over its cap, seen from inside the calls and
// in the store; a run that backs off frees its tenant's slot for another run
// and keeps its shared one; every run is done once.
func TestFiftyWorkers(t *testing.T) {
	if testing.Short() {
		t.Skip("runs thousands of runs; not in -short")
	}
	enginetest.Each(t, fifty)
}

func fifty(t *testing.T, e enginetest.Engine) {
	load := loadOf(e)
	n := load.runs
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	tenants, shared := load.tenants, load.shared
	book := &slotBook{tenants: make([]slotCount, tenants), shared: make([]slotCount, shared), tries: make([]int, n), done: make([]int, n)}
	var ended atomic.Int64
	var sampled bell // a call lasts until the next sample of the store, which so meets it at work
	fl := workflow.Define("fifty", func(ctx workflow.Ctx, i int) (int, error) {
		return workflow.Run(ctx, "work", func(ctx context.Context) (int, error) {
			first := book.tryOf(i)
			book.begin(i)
			select {
			case <-sampled.next():
			case <-ctx.Done(): // the test is over; what is wrong was said there
			}
			if i%3 == 0 && first {
				book.end(i, false)
				return 0, errors.New("try again")
			}
			book.end(i, true)
			ended.Add(1)
			return i, nil
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: load.backoff}))
	}, workflow.Queue(fiftyQueue)).
		LimitBy(tenantCap, func(i int) string { return "tenant:" + strconv.Itoa(i%tenants) }, workflow.ReleaseWhileWaiting()).
		LimitBy(sharedCap, func(i int) string { return "shared:" + strconv.Itoa(i%shared) })

	loc := e.Loc(t)
	stores := make([]*sqlstore.Store, load.stores)
	for i := range stores {
		stores[i] = e.Open(t, loc)
		stores[i].DB().SetMaxOpenConns(fiftyConns)
		stores[i].DB().SetMaxIdleConns(fiftyConns)
	}
	var engs []*engine.Engine
	for i := range fiftyWorkers {
		engs = append(engs, engine.New(stores[i%len(stores)].Backend(), engine.Poll(load.poll), engine.NoScheduler(), engine.Node("fifty"+strconv.Itoa(i)), engine.Logger(nil)))
	}
	began := time.Now()
	var wg sync.WaitGroup
	for p := range 2 * fiftyStores {
		wg.Go(func() {
			for i := p; i < n; i += 2 * fiftyStores {
				if _, err := fl.Start(ctx, engs[p], i); err != nil {
					t.Errorf("start %d: %v", i, err)
					return
				}
			}
		})
	}
	wg.Wait()
	started := time.Now()
	for _, eng := range engs {
		startOn(t, ctx, eng, fl, engine.Queues(fiftyQueue), engine.Slots(load.slots))
	}
	view := e.Open(t, loc)
	view.DB().SetMaxOpenConns(1)
	samples, kept := 0, 0
	for ended.Load() < int64(n) {
		if ctx.Err() != nil {
			t.Fatalf("%d of %d runs ended in time", ended.Load(), n)
		}
		kept += sampleSlots(t, ctx, view.DB(), e, loc)
		samples++
		sampled.ring()
	}
	until(t, ctx, "every run's end to be saved", func() bool { return liveRuns(t, ctx, view.DB(), e, loc) == 0 })
	t.Logf("%d runs: started in %s, done in %s; %d samples of the store, %d times a shared key was full of runs, some backing off",
		n, started.Sub(began).Round(time.Millisecond), time.Since(started).Round(time.Millisecond), samples, kept)
	book.check(t)
	if kept == 0 {
		t.Error("no shared key was seen full of runs, some backing off: the case shows nothing")
	}
	if held := heldSlots(t, ctx, view.DB(), e, loc); held != 0 {
		t.Errorf("%d slots are still held after every run ended", held)
	}
}

func (b *slotBook) tryOf(i int) (first bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tries[i] == 0
}

func (b *slotBook) check(t *testing.T) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.overTenant != 0 || b.overShared != 0 {
		t.Errorf("a tenant ran more than %d calls %d times, a shared key had more than %d runs %d times", tenantCap, b.overTenant, sharedCap, b.overShared)
	}
	if b.freed == 0 {
		t.Error("no run took the tenant slot of one that backs off")
	}
	wrong := 0
	t.Logf("%d times a run took the tenant slot of one that backs off", b.freed)
	for i := range b.done {
		want := 1
		if i%3 == 0 {
			want = 2
		}
		if b.done[i] != 1 || b.tries[i] != want {
			if wrong++; wrong <= 5 {
				t.Errorf("run %d was done %d times in %d tries, want once in %d", i, b.done[i], b.tries[i], want)
			}
		}
	}
	if wrong > 5 {
		t.Errorf("%d runs in all were not done once", wrong)
	}
}

// startOn runs a worker of eng until the test ends.
func startOn(t *testing.T, ctx context.Context, eng *engine.Engine, fl workflow.Definition, opts ...engine.WorkerOption) {
	t.Helper()
	w := eng.Worker(opts...)
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
}

// sampleSlots reads every key's holders in one statement: the runs that hold
// it never pass its cap, the key's own count is theirs, and no run holds a
// tenant's slot while it waits. It answers how many shared keys were full of
// runs, some of them waiting.
func sampleSlots(t *testing.T, ctx context.Context, db *sql.DB, e enginetest.Engine, loc string) (kept int) {
	t.Helper()
	q := fmt.Sprintf("SELECT l.lkey, l.held, COUNT(r.id), COALESCE(SUM(CASE WHEN r.status <> 'running' THEN 1 ELSE 0 END), 0)"+
		" FROM %s l LEFT JOIN %s k ON k.key_hash = l.key_hash AND k.held = 1 LEFT JOIN %s r ON r.id = k.run GROUP BY l.lkey, l.held",
		e.Table(loc, "limits"), e.Table(loc, "run_limits"), e.Table(loc, "runs"))
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var held, holders, waits int
		if err := rows.Scan(&key, &held, &holders, &waits); err != nil {
			t.Fatal(err)
		}
		most := sharedCap
		if key[0] == 't' {
			most = tenantCap
			if waits != 0 {
				t.Errorf("%s: %d runs hold a slot while they wait", key, waits)
			}
		} else if holders == sharedCap && waits > 0 {
			kept++
		}
		if holders > most || held != holders {
			t.Errorf("%s: %d runs hold a slot and the key counts %d, under a cap of %d", key, holders, held, most)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return kept
}

// liveRuns counts the runs that are not done.
func liveRuns(t *testing.T, ctx context.Context, db *sql.DB, e enginetest.Engine, loc string) int {
	return countOf(t, ctx, db, "SELECT COUNT(*) FROM "+e.Table(loc, "runs")+" WHERE status <> 'done'")
}

func heldSlots(t *testing.T, ctx context.Context, db *sql.DB, e enginetest.Engine, loc string) int {
	return countOf(t, ctx, db, "SELECT COALESCE(SUM(held), 0) FROM "+e.Table(loc, "limits"))
}

func countOf(t *testing.T, ctx context.Context, db *sql.DB, q string) (n int) {
	t.Helper()
	if err := db.QueryRowContext(ctx, q).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
