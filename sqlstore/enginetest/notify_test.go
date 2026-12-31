package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/pgnotify"
)

// TestNotifyWakesOtherProcesses: on Postgres with a
// Listener, a run started and a signal sent by another process reach a
// worker whose poll is far away, because the write that made them due also
// sent a notification. Without a Listener the backend does not claim
// CapNotify.
func TestNotifyWakesOtherProcesses(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
	e := enginetest.Postgres(dsn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	listenDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listenDB.Close() })

	sig := workflow.NewSignal[string]("go")
	reached, signalled := make(chan struct{}, 1), make(chan string, 1)
	fl := workflow.Define("notify-wake", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Run(ctx, "reached", func(context.Context) (string, error) {
			reached <- struct{}{}
			return "", nil
		}); err != nil {
			return "", err
		}
		v, err := workflow.Wait(ctx, "go", sig)
		if err != nil {
			return "", err
		}
		// The run reports what it took here: the writer's Result would wait
		// for the writer's own poll.
		return workflow.Run(ctx, "signalled", func(context.Context) (string, error) {
			signalled <- v
			return v, nil
		})
	}, workflow.Accepts(sig))

	loc := e.Loc(t)
	l := newHeard(listenDB)
	a := e.Open(t, loc, sqlstore.WithListener(l))
	b := e.Open(t, loc) // another process: it only writes
	if !a.Backend().Has(backend.CapNotify) || b.Backend().Has(backend.CapNotify) {
		t.Fatalf("CapNotify: with a listener %v, without %v", a.Backend().Has(backend.CapNotify), b.Backend().Has(backend.CapNotify))
	}
	engA := engine.New(a.Backend(), engine.Poll(slowPoll), engine.Node("listener"))
	wA := engA.Worker()
	if err := wA.Register(fl); err != nil {
		t.Fatal(err)
	}
	engB := engine.New(b.Backend(), engine.Poll(slowPoll), engine.Node("writer"))
	runWorker(t, ctx, wA)
	l.waiting(t, ctx, engA)

	since := time.Now()
	h, err := fl.Start(ctx, engB, "x")
	if err != nil {
		t.Fatal(err)
	}
	within(t, reached, since, "a start from another process")

	// The run is parked on its wait; the signal from B makes it due again.
	l.waiting(t, ctx, engA)
	since = time.Now()
	if err := workflow.Send(ctx, engB, h.Ref(), sig, "on"); err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-signalled:
		t.Logf("a signal from another process after %v", time.Since(since).Round(time.Millisecond))
		if v != "on" {
			t.Fatalf("the wait took %q, want %q", v, "on")
		}
	case <-time.After(quick):
		t.Fatalf("a signal from another process not within %v under a %v poll: no wake-up reached the worker", quick, slowPoll)
	}
}

// TestStartTx: a start written in the app's transaction
// exists only if the transaction commits; Wake after the commit has it
// picked up at once; a start that carries a signal is refused.
func TestStartTx(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		fl := workflow.Define("start-tx", func(ctx workflow.Ctx, in string) (string, error) { return "did " + in, nil })
		loc := e.Loc(t)
		s := e.Open(t, loc)
		eng := engine.New(s.Backend(), engine.Poll(slowPoll), engine.Node("tx"))
		if !eng.Has(backend.CapTx) {
			t.Fatal("sqlstore does not claim CapTx")
		}
		w := eng.Worker()
		if err := w.Register(fl); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
		if err := eng.Idle(ctx); err != nil { // the worker's first pass is done
			t.Fatal(err)
		}

		// Rolled back: no run.
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		gone, err := fl.Start(ctx, eng.Tx(tx), "rolled back")
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if _, err := gone.Info(ctx); !errors.Is(err, workflow.ErrNotFound) {
			t.Fatalf("a start in a rolled-back transaction: Info gives %v, want ErrNotFound", err)
		}

		// Committed, then woken: it runs well before the next poll.
		tx, err = s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		h, err := fl.Start(ctx, eng.Tx(tx), "a")
		if err != nil {
			t.Fatal(err)
		}
		// The start woke the worker before the commit; on Postgres its claim
		// cannot see the run yet. Hold tx past that pass, so only Wake can
		// bring the worker back before its poll. (On SQLite the claim waits
		// for the write lock and sees the run once tx commits.)
		if e.Name == "postgres" {
			if err := eng.Idle(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		since := time.Now()
		eng.Wake()
		finished := make(chan struct{})
		var out string
		go func() {
			out, err = h.Result(ctx)
			close(finished)
		}()
		within(t, finished, since, "a committed start after Wake")
		if err != nil || out != "did a" {
			t.Fatalf("%q %v", out, err)
		}

		// A start with a signal is refused, and leaves tx usable.
		tx, err = s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		_, err = eng.StartTx(ctx, tx, workflow.StartRequest{Flow: "start-tx", Signal: &workflow.Delivery{}})
		if !errors.Is(err, workflow.ErrMisuse) {
			t.Fatalf("a start with a signal in the app's transaction: %v, want ErrMisuse", err)
		}
		if h, err = fl.Start(ctx, eng.Tx(tx), "b"); err != nil {
			t.Fatalf("a start in the transaction of a refused one: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		eng.Wake()
		if out, err := h.Result(ctx); err != nil || out != "did b" {
			t.Fatalf("%q %v", out, err)
		}
		var n int
		if err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+e.Table(loc, "runs")).Scan(&n); err != nil || n != 2 {
			t.Fatalf("%d runs, %v; want a and b: the refused start made none", n, err)
		}
	})
}

// TestListenerOptions: WithListener is refused on SQLite and with a nil
// listener; a SQLite store never claims CapNotify.
func TestListenerOptions(t *testing.T) {
	path := enginetest.SQLite().Loc(t)
	if _, err := enginetest.OpenSQLite(path, sqlstore.WithListener(pgnotify.New(nil))); !errors.Is(err, sqlstore.ErrInvalid) {
		t.Fatalf("WithListener on SQLite: %v, want ErrInvalid", err)
	}
	if _, err := enginetest.OpenSQLite(path, sqlstore.WithListener(nil)); !errors.Is(err, sqlstore.ErrInvalid) {
		t.Fatalf("a nil Listener: %v, want ErrInvalid", err)
	}
	s := enginetest.SQLite().Open(t, path)
	if s.Backend().Has(backend.CapNotify) {
		t.Fatal("a SQLite store claims CapNotify")
	}
	if err := s.Backend().Listen(context.Background(), func() {}); !errors.Is(err, sqlstore.ErrInvalid) {
		t.Fatalf("Listen without a listener: %v, want ErrInvalid", err)
	}
}

// TestReserveBesideAListener (Postgres): with the listener on the
// store's own pool of 4 and forty signals waiting on one row, a renewal still
// gets a connection, and so does the first claim of a new node, which records
// the node before it claims.
func TestReserveBesideAListener(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	e := enginetest.Postgres(dsn)
	loc := e.Loc(t)
	l := &poolListener{up: make(chan struct{})}
	s := e.Open(t, loc, sqlstore.WithListener(l))
	l.db = s.DB()
	s.DB().SetMaxOpenConns(4)
	be, other := s.Backend(), e.Open(t, loc).DB()
	lctx, stop := context.WithCancel(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); _ = be.Listen(lctx, func() {}) }()
	defer func() { stop(); <-ended }()
	<-l.up
	held, stuck := planRun(), planRun()
	if _, err := be.Create(ctx, held); err != nil {
		t.Fatal(err)
	}
	got, _, err := be.Claim(ctx, planClaim(1))
	if err != nil || len(got) != 1 {
		t.Fatalf("claim: %d runs, %v", len(got), err)
	}
	if _, err := be.Create(ctx, stuck); err != nil {
		t.Fatal(err)
	}
	tx, err := other.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT id FROM "+e.Table(loc, "runs")+" WHERE id = $1 FOR UPDATE", string(stuck.ID)); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 40 {
		queued := newQueuedCtx(ctx)
		wg.Go(func() {
			if _, err := be.Deliver(queued, stuck.ID, journal.Record{ID: "go", DeliveryID: "s" + strconv.Itoa(i), Output: []byte(`1`), Codec: "json"}); err != nil {
				t.Errorf("deliver: %v", err)
			}
		})
		<-queued.waits
	}
	until(t, ctx, "a signal to wait on the one connection work may hold", func() bool {
		n, err := lockWaits(ctx, other, loc)
		return err == nil && n > 0
	})
	quick, stopQuick := context.WithTimeout(ctx, 5*time.Second)
	defer stopQuick()
	if _, err := be.Renew(quick, held.ID, got[0].Lease, time.Minute); err != nil {
		t.Errorf("a renewal beside a listener and 40 waiting signals: %v", err)
	}
	first := planClaim(1)
	first.Node = "new"
	if _, _, err := be.Claim(quick, first); err != nil {
		t.Errorf("the first claim of a node: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}
