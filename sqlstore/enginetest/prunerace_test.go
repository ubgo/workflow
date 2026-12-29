package enginetest_test

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

func pgOnly(t *testing.T) enginetest.Engine {
	t.Helper()
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	return enginetest.Postgres(dsn)
}

// hold locks runs in a transaction of another client until the returned
// function ends it.
func (r *pruneRig) hold(ids ...workflow.RunID) (release func()) {
	r.t.Helper()
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	for _, id := range ids {
		if _, err := tx.ExecContext(r.ctx, "SELECT id FROM "+r.loc+"runs WHERE id = $1 FOR UPDATE", string(id)); err != nil {
			r.t.Fatal(err)
		}
	}
	return func() { _ = tx.Rollback() }
}

func (r *pruneRig) madeBy(maker, run workflow.RunID) {
	r.t.Helper()
	if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+r.loc+"runs SET made_by = $1 WHERE id = $2", string(maker), string(run)); err != nil {
		r.t.Fatal(err)
	}
}

func (r *pruneRig) count(q string) (n int) {
	r.t.Helper()
	if err := r.s.DB().QueryRowContext(r.ctx, q).Scan(&n); err != nil {
		r.t.Fatal(err)
	}
	return n
}

// TestPrunesAtOnce (Postgres; design 6.5, 6.9): every worker prunes, so four
// do at once, over parents with children and makers with kept runs. None waits
// for another, none fails, and nothing is left but the kept keys.
func TestPrunesAtOnce(t *testing.T) {
	e := pgOnly(t)
	r := newPruneRig(t, e)
	const n = 600
	tmpl := r.done("", false)
	r.done("made", true)
	runs := r.loc + "runs"
	cloneRun(t, r.s, runs, string(tmpl), 3*n)
	q := func(q string, args ...any) {
		t.Helper()
		if _, err := r.s.DB().ExecContext(r.ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	// c1..cn: roots; the next n their children, the last n kept runs they made;
	// the ends are mixed, so each prune's share points into the others'.
	q("UPDATE "+runs+" SET parent = 'c' || (substr(id, 2)::int - $1) WHERE id LIKE 'c%' AND substr(id, 2)::int BETWEEN $1 + 1 AND 2 * $1", n)
	q("UPDATE "+runs+" SET made_by = 'c' || (substr(id, 2)::int - 2 * $1), keep_key = 1, key_hash = 'h' || id, key_ref = 'h' || id WHERE id LIKE 'c%' AND substr(id, 2)::int > 2 * $1", n)
	q("UPDATE " + runs + " SET ended_at = ended_at + (hashtext(id) % 1000)")
	r.clk.Advance(time.Hour)
	time.Sleep(statsLag)
	before := countDeadlocks(t, r.ctx, r.s.DB())
	var wg sync.WaitGroup
	for range 4 {
		be := e.Open(t, r.loc, sqlstore.WithClock(r.clk)).Backend()
		wg.Go(func() {
			for range 3 {
				if _, err := be.Prune(r.ctx, engine.PruneRequest{Before: r.clk.Now(), N: 500}); err != nil {
					t.Errorf("prune: %v", err)
				}
			}
		})
	}
	wg.Wait()
	for range 20 {
		if r.count("SELECT COUNT(*) FROM "+runs+" WHERE pruned = 0") == 0 {
			break
		}
		if _, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: r.clk.Now(), N: 500}); err != nil {
			t.Fatal(err)
		}
	}
	if live, keys, gone := r.count("SELECT COUNT(*) FROM "+runs+" WHERE pruned = 0"), r.count("SELECT COUNT(*) FROM "+runs+" WHERE pruned = 1"), r.count("SELECT COUNT(*) FROM "+r.loc+"gone"); live != 0 || keys != n+1 || gone != 0 {
		t.Errorf("left: %d runs, %d kept keys, %d notes; want 0, %d, 0", live, keys, gone, n+1)
	}
	time.Sleep(statsLag)
	if got := countDeadlocks(t, r.ctx, r.s.DB()) - before; got != 0 {
		t.Errorf("%d deadlocks between prunes", got)
	}
}

// TestPruneBesideHeldRuns (Postgres; design 6.9): whatever run another write
// holds while a prune passes, the prune does not wait, and a later one, once
// the run is free, does what was left.
func TestPruneBesideHeldRuns(t *testing.T) {
	e := pgOnly(t)
	quick := func(t *testing.T, r *pruneRig, req engine.PruneRequest) int {
		t.Helper()
		ctx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		defer cancel()
		n, err := r.be.Prune(ctx, req)
		if err != nil {
			t.Fatalf("a prune beside a held run: %v", err)
		}
		return n
	}
	t.Run("a child, while its parent goes", func(t *testing.T) {
		r := newPruneRig(t, e)
		kid := r.done("", false)
		r.clk.Advance(time.Hour)
		parent := r.done("", false)
		r.childOf(e, parent, kid)
		if n := quick(t, r, engine.PruneRequest{Before: r.clk.Now(), N: 10}); n != 0 { // marks the child
			t.Fatalf("pruned %d runs beside their parent", n)
		}
		r.clk.Advance(time.Hour)
		release := r.hold(kid)
		if n := quick(t, r, engine.PruneRequest{Before: r.clk.Now(), N: 10}); n != 1 {
			t.Fatalf("pruned %d runs, want the parent", n)
		}
		release()
		if n := quick(t, r, engine.PruneRequest{Before: r.clk.Now(), N: 10}); n != 1 || r.count("SELECT COUNT(*) FROM "+r.loc+"gone") != 0 {
			t.Fatalf("the next prune took %d runs, want the child, and no note left", n)
		}
	})
	t.Run("a parent, while its child is read", func(t *testing.T) {
		r := newPruneRig(t, e)
		kid := r.done("", false)
		parent := r.done("", false)
		r.childOf(e, parent, kid)
		r.clk.Advance(time.Hour)
		release := r.hold(parent)
		if n := quick(t, r, engine.PruneRequest{Before: r.clk.Now(), N: 10}); n != 0 {
			t.Fatalf("pruned %d runs beside a parent another write holds", n)
		}
		release()
		if n := quick(t, r, engine.PruneRequest{Before: r.clk.Now(), N: 10}); n != 2 {
			t.Fatalf("the next prune took %d runs, want both", n)
		}
	})
	t.Run("a kept run, while its maker goes", func(t *testing.T) {
		r := newPruneRig(t, e)
		run := r.done("order-9", true)
		first := r.clk.Now()
		if n := quick(t, r, engine.PruneRequest{Before: first.Add(time.Second), N: 10}); n != 1 {
			t.Fatalf("pruned %d runs, want the kept one", n)
		}
		r.clk.Advance(time.Hour)
		maker := r.done("", false)
		r.madeBy(maker, run)
		r.clk.Advance(time.Hour)
		release := r.hold(run)
		if n := quick(t, r, engine.PruneRequest{Before: r.clk.Now(), N: 1}); n != 1 {
			t.Fatalf("pruned %d runs, want the maker", n)
		}
		release()
		// Told of its maker's end or not yet, the key is not forgotten between the ends.
		release = r.hold(run)
		quick(t, r, engine.PruneRequest{Before: r.clk.Now(), KeysBefore: first.Add(time.Minute), N: 10})
		release()
		if r.count("SELECT COUNT(*) FROM "+r.loc+"gone") != 1 {
			t.Fatal("the note of the maker is gone, though the run it made was never told")
		}
		quick(t, r, engine.PruneRequest{Before: r.clk.Now(), KeysBefore: first.Add(time.Minute), N: 10})
		if _, err := r.be.Get(r.ctx, workflow.RunRef{Flow: "pr", Key: "order-9"}); err != nil {
			t.Fatalf("the key is forgotten before its maker's end is past the cut-off: %v", err)
		}
	})
}

// TestMarkRacesTheParentsPrune (Postgres; design 6.9): one prune marks a child
// to wait for its parent and has not committed when another, whose cut-off is
// past the parent's end, comes to the parent. The child is not left waiting
// for a parent that is gone. A trigger holds the mark open for a second.
func TestMarkRacesTheParentsPrune(t *testing.T) {
	r := newPruneRig(t, pgOnly(t))
	kid := r.done("", false)
	r.clk.Advance(time.Hour)
	at := r.clk.Now()
	parent := r.done("", false)
	r.childOf(enginetest.Postgres(""), parent, kid)
	r.clk.Advance(time.Hour)
	for _, q := range []string{
		"CREATE FUNCTION " + r.loc + "slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$",
		"CREATE TRIGGER slow BEFORE UPDATE OF prune_wait ON " + r.loc + "runs FOR EACH ROW WHEN (NEW.prune_wait = 1) EXECUTE FUNCTION " + r.loc + "slow()",
	} {
		if _, err := r.s.DB().ExecContext(r.ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = r.s.DB().ExecContext(context.Background(), "DROP FUNCTION IF EXISTS "+r.loc+"slow() CASCADE")
	})
	marked := make(chan error, 1)
	go func() { _, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: at, N: 10}); marked <- err }()
	until(t, r.ctx, "the mark to be written", func() bool {
		return r.count("SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND query LIKE '%"+r.loc+"runs%'") > 0
	})
	if _, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: r.clk.Now(), N: 10}); err != nil {
		t.Fatal(err)
	}
	if err := <-marked; err != nil {
		t.Fatal(err)
	}
	if _, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: r.clk.Now(), N: 10}); err != nil {
		t.Fatal(err)
	}
	if n := r.count("SELECT COUNT(*) FROM " + r.loc + "runs"); n != 0 {
		t.Fatalf("%d runs of the family are left for good", n)
	}
}

// TestPruneReadsNoWholeTable (Postgres; design 6.9): beside a live parent
// that made most of the runs, and with the planner's statistics saying so, a
// prune of runs that made nothing reads about as many rows as it prunes, not
// the table once for each of them.
func TestPruneReadsNoWholeTable(t *testing.T) {
	e := pgOnly(t)
	r := newPruneRig(t, e)
	db := r.s.DB()
	db.SetMaxOpenConns(1) // one connection, whose counters the test flushes itself
	const many, few = 20000, 40
	runs := r.loc + "runs"
	tmpl := r.done("", false)
	live := planRun()
	if _, err := r.be.Create(r.ctx, live); err != nil {
		t.Fatal(err)
	}
	// Made as they are, not updated: a VACUUM keeps the old versions of updated
	// rows while any other test's transaction is open, and an index still leads
	// to them.
	if _, err := db.ExecContext(r.ctx, "INSERT INTO "+runs+" SELECT (jsonb_populate_record(r, jsonb_build_object('id', 'c' || g, 'parent', $1::text, 'made_by', $1::text, 'prune_wait', 1))).* FROM "+
		runs+" r, generate_series(1, $2::int) g WHERE r.id = $3", string(live.ID), many, string(tmpl)); err != nil {
		t.Fatal(err)
	}
	for range few - 1 {
		r.done("", false)
	}
	r.clk.Advance(time.Hour)
	if _, err := db.ExecContext(r.ctx, "VACUUM ANALYZE "+runs); err != nil {
		t.Fatal(err)
	}
	// read is the rows read so far through each index of the table, and by
	// scans of it.
	read := func() map[string]int64 {
		t.Helper()
		for _, q := range []string{"SELECT pg_stat_force_next_flush()", "SELECT pg_stat_clear_snapshot()"} {
			if _, err := db.ExecContext(r.ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := db.QueryContext(r.ctx, "SELECT indexrelname, idx_tup_read FROM pg_stat_user_indexes WHERE relname = $1 UNION ALL SELECT 'a scan', seq_tup_read FROM pg_stat_user_tables WHERE relname = $1", runs)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := map[string]int64{}
		for rows.Next() {
			var (
				name string
				n    int64
			)
			if err := rows.Scan(&name, &n); err != nil {
				t.Fatal(err)
			}
			out[name] = n
		}
		return out
	}
	before := read()
	if got := r.prune(500); got != few {
		t.Fatalf("pruned %d runs, want %d", got, few)
	}
	for name, n := range read() {
		if n -= before[name]; n > many/2 {
			t.Errorf("a prune of %d runs read %d rows by %s, beside %d others", few, n, name, many)
		}
	}
}

// panicky is a log handler that panics, as code of the app's may.
type panicky struct{ slog.Handler }

func (panicky) Enabled(context.Context, slog.Level) bool  { return true }
func (panicky) Handle(context.Context, slog.Record) error { panic("a broken handler") }

// TestPanicInAWriteLetsGo: a panic inside a write of the store reaches the
// caller, and leaves neither its transaction nor its place at the gate taken:
// the next write goes on, with a pool of one.
func TestPanicInAWriteLetsGo(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc, sqlstore.WithLogger(slog.New(panicky{slog.DiscardHandler})))
		s.DB().SetMaxOpenConns(1)
		be := s.Backend()
		nr := planRun()
		if _, err := be.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DB().ExecContext(ctx, "UPDATE "+runsTable(e, loc)+" SET state = "+ph(e, 1), []byte("not json")); err != nil {
			t.Fatal(err)
		}
		got := make(chan any, 1)
		go func() {
			defer func() { got <- recover() }()
			_, _, err := be.Claim(ctx, planClaim(1)) // logs the run it cannot read
			got <- err
		}()
		select {
		case p := <-got:
			if p != "a broken handler" {
				t.Fatalf("the claim gave %v, want the handler's panic", p)
			}
		case <-ctx.Done():
			t.Fatal("the panic never reached the caller")
		}
		if _, err := be.Create(ctx, planRun()); err != nil {
			t.Fatalf("a write after the panic: %v", err)
		}
	})
}

// TestGetTxReadsInTheTransaction: GetTx sees a run the app's open transaction
// started, by id and by key, with every connection of the pool in use; Get does
// not see it. A keyed start through the engine needs no other connection.
func TestGetTxReadsInTheTransaction(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		loc := e.Loc(t)
		s, other := e.Open(t, loc), e.Open(t, loc)
		s.DB().SetMaxOpenConns(1)
		be := s.Backend()
		fl := workflow.Define("plan", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func(tx *sql.Tx) { _ = tx.Rollback() }(tx)
		h, err := fl.Start(ctx, engine.New(be).Tx(tx), "x", workflow.Key("order-1"))
		if err != nil {
			t.Fatal(err)
		}
		for _, ref := range []workflow.RunRef{h.Ref(), {Flow: "plan", Key: "order-1"}} {
			if r, err := be.GetTx(ctx, tx, ref); err != nil || r.ID != h.Ref().ID || r.Status != journal.RunQueued {
				t.Errorf("GetTx of %v in the transaction: %s %s, %v", ref, r.ID, r.Status, err)
			}
			if _, err := other.Backend().Get(ctx, ref); err == nil {
				t.Errorf("Get of %v sees a run whose transaction has not committed", ref)
			}
		}
	})
}
