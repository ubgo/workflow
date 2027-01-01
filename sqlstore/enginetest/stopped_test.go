package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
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

// frozen is the real clock of a process that stops dead (a suspended machine, a
// SIGSTOP, a lost network) once armed, at the first reading that comes when holds
// says yes: in the middle of a write that has its row, and not before it.
type frozen struct {
	clock.Real
	holds func() bool
	armed atomic.Bool
	hit   chan struct{}
	thaw  chan struct{}
}

func newFrozen() *frozen { return &frozen{hit: make(chan struct{}), thaw: make(chan struct{})} }

// arm makes the clock stop inside the next write that holds the row of the table
// whose column has the value, which db sees from outside.
func (f *frozen) arm(t *testing.T, ctx context.Context, db *sql.DB, table, column, value string) {
	f.holds = func() bool {
		var one int
		err := db.QueryRowContext(ctx, "SELECT 1 FROM "+table+" WHERE "+column+" = $1 FOR UPDATE SKIP LOCKED", value).Scan(&one)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			t.Error(err)
		}
		return errors.Is(err, sql.ErrNoRows)
	}
	if f.holds() {
		t.Fatalf("no free row of %s has the %s %s", table, column, value)
	}
	f.armed.Store(true)
}

// stopped waits until a write stopped with its row; over is when that write ended
// without it.
func (f *frozen) stopped(t *testing.T, over <-chan error) {
	t.Helper()
	select {
	case <-f.hit:
	case err := <-over:
		t.Fatalf("the write never read the clock with its row locked, and ended: %v", err)
	}
}

func (f *frozen) Now() time.Time {
	if f.armed.Load() && f.holds() && f.armed.CompareAndSwap(true, false) {
		close(f.hit)
		<-f.thaw
	}
	return time.Now()
}

// A worker that stops dead in the middle of a write holds the row's lock, which
// hides the run from every claim whatever the lease says. The store has Postgres
// end such a session, so the run goes on without it.
func TestAFrozenWriteLosesItsRun(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	loc := e.Loc(t)
	clk := newFrozen()
	other := e.Open(t, loc, sqlstore.WithClock(clock.Real{}))
	a, b := e.Open(t, loc, sqlstore.WithClock(clk)).Backend(), other.Backend()
	if _, err := a.Create(ctx, planRun()); err != nil {
		t.Fatal(err)
	}
	cs, _, err := a.Claim(ctx, frozenClaim("a", 1, time.Second))
	if err != nil || len(cs) != 1 {
		t.Fatal(len(cs), err)
	}
	clk.arm(t, ctx, other.DB(), loc+"runs", "id", string(cs[0].Row.ID))
	done := make(chan error, 1)
	go func() {
		_, err := a.Settle(ctx, cs[0].Lease, journal.Settlement{Run: cs[0].Row.ID, Status: journal.RunWaiting})
		done <- err
	}()
	clk.stopped(t, done)
	thaw := sync.OnceFunc(func() { close(clk.thaw) })
	defer thaw() // also when no claim takes the run
	soon, stop := context.WithTimeout(ctx, 25*time.Second)
	defer stop()
	until(t, soon, "a claim to take the run, whose lease of 1s ended long ago", func() bool {
		got, _, err := b.Claim(ctx, frozenClaim("b", 1, time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		return len(got) == 1
	})
	thaw()
	if err := <-done; err == nil {
		t.Error("the late settle was taken")
	}
}

// A reader that stops dead between two statements holds no row, but its snapshot keeps
// vacuum from each row that changed since, in the whole database. Postgres ends it too.
func TestAFrozenReadLetsGoOfItsSnapshot(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	direct := enginetest.Postgres(dsn)
	loc := direct.Loc(t)
	db := direct.Open(t, loc).DB()
	link, through := newProxy(t, dsn)
	be := through.Open(t, loc).Backend()
	stopped, goOn := link.stopAt("WHERE blocked > ")
	defer goOn()
	over := make(chan error, 1)
	go func() { _, err := be.Waiters(ctx, "", 10); over <- err }()
	select {
	case <-stopped:
	case err := <-over:
		t.Fatalf("the read never came to its second statement: %v", err)
	}
	open := func() (n int) {
		const q = "SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = $1 AND state LIKE 'idle in transaction%'"
		if err := db.QueryRowContext(ctx, q, link.session()).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	until(t, ctx, "the read to stand open", func() bool { return open() == 1 })
	soon, stop := context.WithTimeout(ctx, 25*time.Second)
	defer stop()
	until(t, soon, "Postgres to end the silent read", func() bool { return open() == 0 })
	goOn()
	<-over
}

// The same in the first step of a claim, which holds the flow's row: the claims
// of the other workers that serve the flow wait for it, and go on once the
// silent session was ended.
func TestAFrozenClaimHoldsUpTheFleetForShort(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	loc := e.Loc(t)
	clk, bclk := newFrozen(), clock.NewFake(time.Now())
	other := e.Open(t, loc, sqlstore.WithClock(bclk))
	a, b := e.Open(t, loc, sqlstore.WithClock(clk)).Backend(), other.Backend()
	req := frozenClaim("b", 5, 2*time.Second)
	req.LiveWithin = 2 * time.Second // its record is due every half second
	req.Flows["zother"] = req.Flows["plan"]
	if _, _, err := b.Claim(ctx, req); err != nil {
		t.Fatal(err)
	}
	clk.arm(t, ctx, other.DB(), loc+"flows", "name", "plan")
	done := make(chan error, 1)
	go func() { _, _, err := a.Claim(ctx, frozenClaim("a", 1, time.Second)); done <- err }()
	clk.stopped(t, done)
	bclk.Advance(600 * time.Millisecond)
	nr := planRun()
	nr.Flow = "zother"
	if _, err := b.Create(ctx, nr); err != nil {
		t.Fatal(err)
	}
	took, failed := 0, 0
	for begun := time.Now(); took == 0 && time.Since(begun) < 25*time.Second; {
		cctx, stop := context.WithTimeout(ctx, 2*time.Second) // as the engine bounds it: one lease
		got, _, err := b.Claim(cctx, req)
		stop()
		took += len(got)
		if err != nil {
			failed++
		}
	}
	close(clk.thaw)
	t.Logf("the frozen claim: %v", <-done)
	if failed == 0 {
		t.Error("no claim waited for the frozen one: this shows nothing")
	}
	if took == 0 {
		t.Errorf("25s on, %d claims failed and the run of another flow was not taken", failed)
	}
}

// A claim that waits for a row, beside work that waits for others, leaves a
// renewal its connection.
func TestAWaitingClaimLeavesARenewalItsConnection(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	loc := e.Loc(t)
	s := e.Open(t, loc)
	s.DB().SetMaxOpenConns(4)
	other := e.Open(t, loc).DB()
	be := s.Backend()
	if _, err := be.Create(ctx, planRun(), planRun()); err != nil {
		t.Fatal(err)
	}
	cs, _, err := be.Claim(ctx, planClaim(2))
	if err != nil || len(cs) != 2 {
		t.Fatal(len(cs), err)
	}
	release := holdRow(t, other, loc+"runs", cs[1].Row.ID)
	ftx, err := other.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	defer ftx.Rollback()
	if _, err := ftx.Exec("SELECT name FROM " + loc + "flows WHERE name = 'plan' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	bctx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() { _, _ = be.Deliver(bctx, cs[1].Row.ID, journal.Record{ID: "go"}) })
	}
	waits := func(n int) func() bool {
		return func() bool { got, err := lockWaits(ctx, other, loc); return err == nil && got == n }
	}
	until(t, ctx, "work to wait for the row", waits(2)) // on all the connections it may hold
	renew := func() (time.Duration, error) {
		rctx, rstop := context.WithTimeout(ctx, 5*time.Second)
		defer rstop()
		at := time.Now()
		_, err := be.Renew(rctx, cs[0].Row.ID, cs[0].Lease, time.Minute)
		return time.Since(at), err
	}
	d, err := renew()
	t.Logf("beside work alone: %v after %v", err, d)
	wg.Go(func() { r := planClaim(1); r.Node = "n2"; _, _, _ = be.Claim(bctx, r) })
	until(t, ctx, "the claim to wait too", waits(3))
	d, err = renew()
	stop()
	wg.Wait()
	release()
	_ = ftx.Rollback()
	if err != nil {
		t.Errorf("a renewal beside a waiting claim: %v after %v", err, d)
	}
}

// A database that lost its last commits (a failover to an asynchronous replica,
// a crash with synchronous_commit off, a restore) gives the run to a second
// worker while the first still holds its lease. The second lease's token is
// another one, so the first is fenced as after any takeover.
func TestALostCommitGivesNoTokenTwice(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	for _, lost := range []bool{false, true} { // false: the control, a lease taken over the usual way
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		var acts, stale atomic.Int32
		began := make(chan string, 4)
		first := make(chan struct{})
		on := func(node string) workflow.Flow[string, string] { // the flow as the worker of the node has it
			return workflow.Define("tokens", func(ctx workflow.Ctx, in string) (string, error) {
				return workflow.Run(ctx, "charge", func(ctx context.Context) (string, error) {
					n := acts.Add(1)
					began <- node
					select {
					case <-ctx.Done():
						if n == 1 {
							stale.Add(1) // fenced, as it should be
							close(first)
						}
						return "", ctx.Err()
					case <-time.After(time.Duration(n) * 4 * time.Second): // over a lease
					}
					if n == 1 {
						defer close(first)
					}
					return "by " + string(rune('0'+n)), nil
				})
			})
		}
		start := func(be backend.Backend, node string) *engine.Engine {
			eng := engine.New(be, engine.Node(node), engine.Lease(3*time.Second), engine.Poll(50*time.Millisecond), engine.Logger(nil))
			w := eng.Worker(engine.Slots(1))
			if err := w.Register(on(node)); err != nil {
				t.Fatal(err)
			}
			stop := launch(ctx, w)
			t.Cleanup(func() { _ = stop() })
			return eng
		}
		starter := engine.New(s.Backend(), engine.StartOnly())
		h, err := on("").Start(ctx, starter, "x", workflow.Key("k"))
		if err != nil {
			t.Fatal(err)
		}
		runs := loc + "runs"
		exec := func(q string) {
			if _, err := s.DB().ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		exec("CREATE TABLE " + loc + "keep AS SELECT * FROM " + runs) // what the replica has
		start(s.Backend(), "a")
		begins := func(node string) (token string) {
			select {
			case got := <-began:
				if got != node {
					t.Fatalf("lost=%v: worker %s began the action, want %s", lost, got, node)
				}
			case <-ctx.Done():
				t.Fatalf("lost=%v: worker %s never took the run", lost, node)
			}
			if err := s.DB().QueryRowContext(ctx, "SELECT token FROM "+runs).Scan(&token); err != nil {
				t.Fatal(err)
			}
			return token
		}
		firstToken := begins("a")
		second := e.Open(t, loc).Backend() // before the change: its claim comes before the first worker's next renewal
		if lost {
			exec("BEGIN; DELETE FROM " + loc + "records; DELETE FROM " + runs + "; INSERT INTO " + runs + " SELECT * FROM " + loc + "keep; COMMIT")
		} else {
			exec("UPDATE " + runs + " SET lease_until = 1, claim_at = 1, wake_at = 1")
		}
		start(second, "b")
		if token := begins("b"); token == firstToken {
			t.Errorf("lost=%v: the second worker's lease has the token of the first one's", lost)
		}
		<-first
		out, err := h.Result(ctx)
		t.Logf("lost=%v: the first worker's action fenced: %v; the run's result %q, %v; the action began %d times", lost, stale.Load() == 1, out, err, acts.Load())
		if stale.Load() == 0 {
			t.Errorf("lost=%v: the first worker was never fenced, and its result was taken: %q", lost, out)
		}
	}
}
