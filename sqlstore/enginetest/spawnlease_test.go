package enginetest_test

import (
	"context"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// slowStarts is a store on which the start of a group takes longer than a lease:
// four times, a hundred children apart or more, the insert of a child stops until
// the lease is due for another renewal, a third of it each time.
type slowStarts struct {
	*sqlstore.Backend
	asked       chan struct{} // a renewal was sent
	waits       atomic.Int64  // renewals that have no answer yet
	mu          sync.Mutex
	kids, stops int
	here        int             // stops in the write of children under way
	create      context.Context // of that write
	clk         *lateClock      // the engine's
}

// lateClock is the real clock, with what a test adds to it.
type lateClock struct {
	clock.Clock
	late atomic.Int64
}

func (c *lateClock) Now() time.Time { return c.Clock.Now().Add(time.Duration(c.late.Load())) }

const slowStops = 4

func (b *slowStarts) Renew(ctx context.Context, run journal.RunID, l journal.Lease, d time.Duration) (bool, error) {
	b.waits.Add(1)
	defer b.waits.Add(-1)
	select {
	case b.asked <- struct{}{}:
	default:
	}
	return b.Backend.Renew(ctx, run, l, d)
}

func (b *slowStarts) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	b.mu.Lock()
	b.create, b.here = ctx, 0
	b.mu.Unlock()
	return b.Backend.Create(ctx, runs...)
}

// before is told of each statement. The renewal it waits for cannot pass the write
// it stops: on Postgres that holds the parent's row, on SQLite the file.
func (b *slowStarts) before(q string) {
	if !strings.HasPrefix(q, "INSERT INTO ") || !strings.Contains(q, "runs ") {
		return // not a new run
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.kids++; b.kids%100 != 99 || b.stops == slowStops {
		return
	}
	if b.here > 0 { // no renewal passes in between: such a write outlasts the lease
		<-b.create.Done()
		return
	}
	select { // one that was sent earlier is no news
	case <-b.asked:
	default:
	}
	// This write is a slow one, however soon the renewal comes: else the next would be bigger.
	b.clk.late.Add(int64(250 * time.Millisecond))
	if b.waits.Load() > 0 { // it did not pass between the writes before this one: let it pass now
		return
	}
	select {
	case <-b.asked:
		b.stops++
		b.here++
	case <-b.create.Done(): // the pass has lost its lease
	}
}

// On a slow database the start of a group takes longer than the lease. A write of
// children holds the parent's row on Postgres, and a renewal waits for it: the
// pass renews between two writes, and starts every child without losing its lease.
// It takes an engine that makes fewer than 200 children in one write while the store is
// slow (startChunk in engine/children.go is 100): a second stop inside one write waits
// until the lease is lost.
func TestAGroupStartsLongerThanALease(t *testing.T) {
	const lease, n = 6 * time.Second, 2500
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		loc := e.Loc(t)
		healthy := e.Open(t, loc)
		dsn := loc + "?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)"
		if e.Name == "postgres" {
			dsn = os.Getenv(enginetest.EnvPostgres)
		}
		be := &slowStarts{asked: make(chan struct{}, 1), create: t.Context(), clk: &lateClock{Clock: clock.Real{}}}
		slow := faults{every: be.before}
		be.Backend = openFaulty(t, e, healthy, dsn, loc, &slow).Backend()
		var mu sync.Mutex
		var once sync.Once
		settled := make(chan struct{})
		var left []journal.PassLeft // how the parent's passes ended
		eng := engine.New(be, engine.Clock(be.clk), engine.Lease(lease), engine.Poll(20*time.Millisecond), engine.GiveBackDelay(time.Millisecond),
			engine.Observe(func(o journal.Observed) {
				if o.Flow == "fan" && o.Left != "" {
					mu.Lock()
					left = append(left, o.Left)
					mu.Unlock()
					if o.Left == journal.PassSettled {
						once.Do(func() { close(settled) })
					}
				}
			}))
		child := workflow.Define("kid", func(_ workflow.Ctx, i int) (int, error) { return i, nil })
		parent := workflow.Define("fan", func(ctx workflow.Ctx, n int) (int, error) {
			in := make([]int, n)
			for i := range in {
				in[i] = i
			}
			g, err := workflow.Spawn(ctx, "kids", child, in, workflow.CountsOnly())
			if err != nil {
				return 0, err
			}
			all, err := workflow.Wait(ctx, "all", g.Done())
			return all.Succeeded, err
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		w := eng.Worker()
		if err := w.Register(parent); err != nil {
			t.Fatal(err)
		}
		stop := launch(ctx, w)
		defer stop() // how it ends is not this test's question
		if _, err := parent.Start(ctx, eng, n); err != nil {
			t.Fatal(err)
		}
		// No worker runs the children: the parent's pass that made them all settles.
		select {
		case <-settled:
		case <-ctx.Done():
			mu.Lock()
			defer mu.Unlock()
			t.Fatalf("no pass of the parent made its group; they ended: %v", left)
		}
		if be.stops != slowStops {
			t.Errorf("the start was held for %d renewals, want %d: this test shows nothing", be.stops, slowStops)
		}
		var kids int
		if err := healthy.DB().QueryRowContext(ctx, "SELECT count(*) FROM "+e.Table(loc, "runs")+" WHERE flow = 'kid'").Scan(&kids); err != nil || kids != n {
			t.Errorf("the group has %d of %d children, %v", kids, n, err)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, l := range left {
			if l != journal.PassSettled {
				t.Errorf("a pass of the parent ended as %q; all: %v", l, left)
			}
		}
	})
}
