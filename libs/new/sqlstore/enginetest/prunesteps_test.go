package enginetest_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// A run whose delete takes longer than a call has stops no other (Postgres): the prune
// tries it alone, puts it off for an hour, and takes all the rest in the same call.
func TestARunTooLargeToPruneStopsNoOther(t *testing.T) {
	r := newPruneRig(t, enginetest.PostgresOnly(t))
	first := r.done("", false)
	r.clk.Advance(time.Minute)
	slow := r.done("", false)
	r.clk.Advance(time.Minute)
	cloneRun(t, r.s, r.loc+"runs", string(r.done("", false)), 20)
	r.clk.Advance(time.Minute)
	_, open := stopWrites(t, r.ctx, r.s.DB(), r.loc, "BEFORE DELETE", "WHEN (OLD.id = '"+string(slow)+"')")
	call := func() (int, error) {
		ctx, cancel := context.WithTimeout(r.ctx, 12*time.Second)
		defer cancel()
		return r.be.Prune(ctx, backend.PruneRequest{Before: r.clk.Now(), N: 500})
	}
	if n, err := call(); err != nil || n != 22 {
		t.Fatalf("beside a run that cannot be deleted in time the prune took %d runs (%v), want the other 22", n, err)
	}
	if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: first}); err == nil {
		t.Error("the run that is older than the slow one is still there")
	}
	if n := r.countRuns("id = '" + string(slow) + "'"); n != 1 {
		t.Fatalf("%d rows of the slow run, want 1", n)
	}
	open() // now it could go: that the next prune leaves it says that it was put off
	if n, err := call(); err != nil || n != 0 {
		t.Fatalf("the next prune took %d runs (%v), want none for an hour", n, err)
	}
	r.clk.Advance(2 * time.Hour)
	if n, err := call(); err != nil || n != 1 {
		t.Fatalf("a prune two hours later took %d runs (%v), want the one that was put off", n, err)
	}
}

// The step that was cut off at a slow run gave the runs beside it back. When another
// client has the slow one by the time it is tried alone, the prune goes on with the
// others (Postgres).
func TestASlowRunThatIsHeldStopsNoOther(t *testing.T) {
	r := newPruneRig(t, enginetest.PostgresOnly(t))
	r.done("", false)
	r.clk.Advance(time.Minute)
	slow := r.done("", false)
	r.clk.Advance(time.Minute)
	cloneRun(t, r.s, r.loc+"runs", string(r.done("", false)), 20)
	r.clk.Advance(time.Minute)
	atIt, _ := stopWrites(t, r.ctx, r.s.DB(), r.loc, "BEFORE DELETE", "WHEN (OLD.id = '"+string(slow)+"')")

	type answer struct {
		n   int
		err error
	}
	pruned := make(chan answer, 1)
	go func() {
		ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
		defer cancel()
		n, err := r.be.Prune(ctx, backend.PruneRequest{Before: r.clk.Now(), N: 500})
		pruned <- answer{n, err}
	}()
	atIt()

	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	held := make(chan error, 1)
	go func() { // it waits for the step, and has the row as soon as that is cut off
		_, err := tx.ExecContext(r.ctx, "SELECT id FROM "+r.loc+"runs WHERE id = $1 FOR UPDATE", string(slow))
		held <- err
	}()
	if err := <-held; err != nil {
		t.Fatal(err)
	}
	if got := <-pruned; got.err != nil || got.n != 22 {
		t.Fatalf("beside a slow run that another client holds the prune took %d runs (%v), want the other 22", got.n, got.err)
	}
	if n := r.countRuns("id = '" + string(slow) + "'"); n != 1 {
		t.Fatalf("%d rows of the slow run, want 1", n)
	}
}

// A step of a prune takes a bounded number of runs, and begins no other once it was at
// work for a second (Postgres, where a trigger can note the transaction of each delete).
func TestAStepOfAPruneIsShort(t *testing.T) {
	r := newPruneRig(t, enginetest.PostgresOnly(t))
	slow := r.done("", false)
	r.clk.Advance(time.Minute)
	cloneRun(t, r.s, r.loc+"runs", string(r.done("", false)), 249)
	r.clk.Advance(time.Hour)
	exec := func(q string) {
		t.Helper()
		if _, err := r.s.DB().ExecContext(context.WithoutCancel(r.ctx), q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE " + r.loc + "steps (tx BIGINT, id TEXT)")
	t.Cleanup(func() {
		exec("DROP FUNCTION " + r.loc + "step() CASCADE")
		exec("DROP TABLE " + r.loc + "steps")
	})
	exec("CREATE FUNCTION " + r.loc + "step() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO " +
		r.loc + "steps VALUES (txid_current(), OLD.id); RETURN OLD; END $$")
	exec("CREATE TRIGGER step BEFORE DELETE ON " + r.loc + "runs FOR EACH ROW EXECUTE FUNCTION " + r.loc + "step()")
	_, open := stopWrites(t, r.ctx, r.s.DB(), r.loc, "BEFORE DELETE", "WHEN (OLD.id = '"+string(slow)+"')")

	type answer struct {
		n   int
		err error
	}
	pruned := make(chan answer, 1)
	go func() {
		n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), N: 500})
		pruned <- answer{n, err}
	}()
	until(t, r.ctx, "the delete of the oldest run to be at it for longer than a step", func() bool {
		const q = `SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event = 'advisory' AND query LIKE '%' || $1 || '%'
			AND clock_timestamp() - query_start > INTERVAL '1.1 seconds'`
		n := 0
		err := r.s.DB().QueryRowContext(r.ctx, q, r.loc).Scan(&n)
		return err == nil && n > 0
	})
	open()
	if got := <-pruned; got.err != nil || got.n != 251 {
		t.Fatalf("pruned %d runs (%v), want 251", got.n, got.err)
	}
	if n := r.count("SELECT COUNT(*) FROM " + r.loc + "steps WHERE tx = (SELECT tx FROM " + r.loc + "steps WHERE id = '" + string(slow) + "')"); n != 1 {
		t.Errorf("the step whose first run took more than a second deleted %d runs, want that one alone", n)
	}
	if most := r.count("SELECT MAX(c) FROM (SELECT COUNT(*) AS c FROM " + r.loc + "steps GROUP BY tx) x"); most > 100 {
		t.Errorf("one transaction deleted %d runs, want at most 100", most)
	}
}
