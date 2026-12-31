package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
)

// oneAtATime is a run under a key that takes one run and refuses the next.
func oneAtATime() backend.NewRun {
	nr := planRun()
	nr.Limits = []journal.LimitKey{{Key: "reindex", Max: 1, SkipWhenFull: true}}
	return nr
}

// lockWaits is how many statements on the tables of loc wait for a lock.
func lockWaits(ctx context.Context, db *sql.DB, loc string) (n int, err error) {
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%' || $1 || '%'", loc).Scan(&n)
	return n, err
}

// stopWrites makes the write that when names (the time, event and condition of a
// row trigger on the runs of loc) wait for a lock, from inside its statement, until
// open is called. atIt waits for the first such write.
func stopWrites(t *testing.T, ctx context.Context, db *sql.DB, loc, when, cond string) (atIt, open func()) {
	t.Helper()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(q string) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	lock := "hashtextextended('" + loc + "', 0)"
	exec("SELECT pg_advisory_lock(" + lock + ")")
	open = sync.OnceFunc(func() {
		if _, err := conn.ExecContext(context.WithoutCancel(ctx), "SELECT pg_advisory_unlock("+lock+")"); err != nil {
			t.Errorf("let the write go on: %v", err)
		}
		_ = conn.Close()
	})
	t.Cleanup(func() {
		open()
		_, _ = db.ExecContext(context.Background(), "DROP FUNCTION IF EXISTS "+loc+"stop() CASCADE")
	})
	exec("CREATE FUNCTION " + loc + "stop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock_shared(" + lock +
		"); IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$")
	exec("CREATE TRIGGER stop " + when + " ON " + loc + "runs FOR EACH ROW " + cond + " EXECUTE FUNCTION " + loc + "stop()")
	atIt = func() {
		t.Helper()
		until(t, ctx, "a write to stop", func() bool {
			n := 0
			err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event = 'advisory' AND query LIKE '%' || $1 || '%'", loc).Scan(&n)
			return err == nil && n > 0
		})
	}
	return atIt, open
}

// overOrWaits runs do beside a stopped write, until it is over or waits for a lock
// too. The answer waits for its end.
func overOrWaits(t *testing.T, ctx context.Context, db *sql.DB, loc string, do func() error) (end func()) {
	t.Helper()
	was, err := lockWaits(ctx, db, loc)
	if err != nil {
		t.Fatal(err)
	}
	over := make(chan error, 1)
	go func() { over <- do() }()
	until(t, ctx, "a call to be over, or to wait beside the stopped write", func() bool {
		n, err := lockWaits(ctx, db, loc)
		return err == nil && n > was || len(over) > 0
	})
	return func() {
		t.Helper()
		if err := <-over; err != nil {
			t.Fatal(err)
		}
	}
}

// TestAStartThatMakesNothingLocksNothing (design 6.2.1): the app's transaction
// asks for a start that is refused, or for a run that is there, and stays open.
// Nothing of the call is left in it: the running job renews its lease and
// ends, a call of several runs made none of them, and the transaction goes on.
func TestAStartThatMakesNothingLocksNothing(t *testing.T) {
	e := pgOnly(t) // a SQLite file has one writer: there the open transaction holds up everybody
	for _, c := range []struct {
		name string
		want error
		runs func(running backend.NewRun) []backend.NewRun
	}{
		{"skipped", workflow.ErrSkipped, func(backend.NewRun) []backend.NewRun { return []backend.NewRun{oneAtATime()} }},
		{"skipped after another", workflow.ErrSkipped, func(backend.NewRun) []backend.NewRun { return []backend.NewRun{planRun(), oneAtATime()} }},
		{"the key's run", nil, func(running backend.NewRun) []backend.NewRun {
			again := oneAtATime()
			again.Key = running.Key
			return []backend.NewRun{again}
		}},
		{"the key's run with another input", journal.ErrKeyConflict, func(running backend.NewRun) []backend.NewRun {
			again := oneAtATime()
			again.Key, again.Input, again.InputFP = running.Key, []byte(`{"n":2}`), "sha256:other"
			return []backend.NewRun{again}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			s := e.Open(t, e.Loc(t))
			be := s.Backend()
			job := oneAtATime()
			job.Key = "nightly"
			if _, err := be.Create(ctx, job); err != nil {
				t.Fatal(err)
			}
			cs, _, err := be.Claim(ctx, planClaim(1))
			if err != nil || len(cs) != 1 {
				t.Fatalf("claimed %d runs, %v", len(cs), err)
			}
			if ok, _, err := be.Admit(ctx, backend.Admission{Run: job.ID, Lease: cs[0].Lease, Keys: job.Limits}); err != nil || !ok {
				t.Fatalf("admit: %v, %v", ok, err)
			}
			tx, err := s.DB().BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			runs := c.runs(job)
			got, err := be.StartTx(ctx, tx, runs...)
			if !errors.Is(err, c.want) || c.want == nil && (len(got) != 1 || got[0].ID != job.ID || !got[0].Existing) {
				t.Fatalf("the start: %+v, %v; want %v", got, err, c.want)
			}
			soon, stop := context.WithTimeout(ctx, 5*time.Second)
			defer stop()
			if _, err := be.Renew(soon, job.ID, cs[0].Lease, time.Minute); err != nil {
				t.Errorf("the running job cannot renew its lease beside the open transaction: %v", err)
			}
			if _, err := be.Settle(soon, cs[0].Lease, journal.Settlement{Run: job.ID, Status: journal.RunDone}); err != nil {
				t.Errorf("the running job cannot end beside the open transaction: %v", err)
			}
			free := planRun()
			if _, err := be.StartTx(ctx, tx, free); err != nil {
				t.Fatalf("the next start in the same transaction: %v", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if _, err := be.Get(ctx, workflow.RunRef{ID: free.ID}); err != nil {
				t.Errorf("the run started after it: %v", err)
			}
			for _, nr := range runs {
				if _, err := be.Get(ctx, workflow.RunRef{ID: nr.ID}); !errors.Is(err, journal.ErrNotFound) {
					t.Errorf("run %s of the call that made nothing: %v, want ErrNotFound", nr.ID, err)
				}
			}
		})
	}
}

// TestStartTxWantsReadCommitted (Postgres): a transaction that reads from a
// snapshot would count a limit's runs, and read the pauses, as they were before
// it took their locks. It is refused, and nothing is started.
func TestStartTxWantsReadCommitted(t *testing.T) {
	e := pgOnly(t)
	for name, c := range map[string]struct {
		level sql.IsolationLevel
		want  error
	}{
		"read committed":  {sql.LevelReadCommitted, workflow.ErrSkipped},
		"repeatable read": {sql.LevelRepeatableRead, sqlstore.ErrInvalid},
		"serializable":    {sql.LevelSerializable, sqlstore.ErrInvalid},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			s := e.Open(t, e.Loc(t))
			be := s.Backend()
			tx, err := s.DB().BeginTx(ctx, &sql.TxOptions{Isolation: c.level})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			var n int
			if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM pg_tables").Scan(&n); err != nil { // its snapshot
				t.Fatal(err)
			}
			if _, err := be.Create(ctx, oneAtATime()); err != nil {
				t.Fatal(err)
			}
			if _, err := be.StartTx(ctx, tx, oneAtATime()); !errors.Is(err, c.want) {
				t.Errorf("a start past the full limit: %v, want %v", err, c.want)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if rows, err := be.Query(ctx, backend.RunQuery{}); err != nil || len(rows.Runs) != 1 {
				t.Errorf("%d runs (%v), want the first alone", len(rows.Runs), err)
			}
		})
	}
}

// nth is a tracer that calls fn before the nth statement from its making on.
type nth struct {
	left int
	fn   func()
}

func (n *nth) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	if n.left--; n.left == 0 {
		n.fn()
	}
	return ctx
}

func (*nth) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TestACancelledStartTxLeavesNoRun (Postgres): the ctx of the call ends before
// each of its statements in turn, and the app's transaction, which has a ctx of
// its own, commits. A run exists only when the call said so.
func TestACancelledStartTxLeavesNoRun(t *testing.T) {
	e := pgOnly(t)
	loc := e.Loc(t)
	e.Open(t, loc)
	tr := &nth{}
	db := tracedDB(t, tr)
	db.SetMaxOpenConns(1) // the tracer counts the statements of one connection at a time
	s, err := sqlstore.Open(db, pg.Dialect{}, sqlstore.WithTablePrefix(loc))
	if err != nil {
		t.Fatal(err)
	}
	be, commits := s.Backend(), 0
	for k := 1; ; k++ {
		tx, err := db.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		nr := planRun()
		nr.Limits = []journal.LimitKey{{Key: string(nr.ID), Max: 1, SkipWhenFull: true}}
		ctx, cancel := context.WithCancel(t.Context())
		tr.left, tr.fn = k, cancel
		_, started := be.StartTx(ctx, tx, nr)
		over := tr.left > 0 // the call has fewer statements
		tr.left = 0
		cancel()
		committed := tx.Commit()
		if committed == nil {
			commits++
		}
		_, there := be.Get(t.Context(), workflow.RunRef{ID: nr.ID})
		if want := started == nil && committed == nil; (there == nil) != want {
			t.Fatalf("cancelled at statement %d: the start says %v, the commit %v, and reading the run %v", k, started, committed, there)
		}
		if over {
			if started != nil || k < 8 || commits < 3 {
				t.Fatalf("%d statements, %d commits, the last start: %v", k, commits, started)
			}
			return
		}
	}
}

// TestACancelledWriteSaysSo (Postgres): the caller's ctx ends between two
// statements of a write, so the second is never sent. database/sql rolls the
// transaction back, and the error is the ctx's, not only that the transaction is
// over.
func TestACancelledWriteSaysSo(t *testing.T) {
	r := newDeadRig(t, pgOnly(t))
	top := r.running(nil)
	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	be := r.traced(&before{part: "runs", arg: string(top.Row.ID), fn: cancel})
	_, err := be.Settle(ctx, top.Lease, journal.Settlement{Run: top.Row.ID, Status: journal.RunDone})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("the settle: %v; want context.Canceled in it", err)
	}
}
