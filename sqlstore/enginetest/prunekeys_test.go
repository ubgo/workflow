package enginetest_test

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// holdRow locks a run's row in a transaction of its own until the answer is
// called.
func holdRow(t *testing.T, db *sql.DB, table string, id workflow.RunID) (release func()) {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("SELECT id FROM "+table+" WHERE id = $1 FOR UPDATE", string(id)); err != nil {
		t.Fatal(err)
	}
	return func() { _ = tx.Rollback() }
}

// heldRow reports whether another transaction holds a run's row.
func heldRow(t *testing.T, db *sql.DB, table string, id workflow.RunID) bool {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	_, err = tx.Exec("SELECT id FROM "+table+" WHERE id = $1 FOR UPDATE NOWAIT", string(id))
	return err != nil
}

// TestPruneLeavesAKeyInOtherHands (Postgres; design 6.5): another write holds an
// older run of a key. A prune takes neither run of the key and does not wait;
// the next takes both.
func TestPruneLeavesAKeyInOtherHands(t *testing.T) {
	e := pgOnly(t)
	r := newPruneRig(t, e)
	old := r.done("k", false)
	r.clk.Advance(time.Second)
	r.done("k", false)
	r.clk.Advance(time.Hour)
	release := r.hold(old)
	ctx, cancel := context.WithTimeout(r.ctx, 3*time.Second)
	defer cancel()
	n, err := r.be.Prune(ctx, backend.PruneRequest{Before: r.clk.Now(), N: 10})
	if err != nil || n != 0 {
		t.Fatalf("beside the held row: %d pruned, %v; want none, at once", n, err)
	}
	release()
	if n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), N: 10}); err != nil || n != 2 {
		t.Fatalf("once it is free: %d pruned, %v; want 2", n, err)
	}
}

// TestForgetLeavesARowInOtherHands (Postgres): the same for the row of a kept key.
func TestForgetLeavesARowInOtherHands(t *testing.T) {
	e := pgOnly(t)
	r := newPruneRig(t, e)
	old := r.done("k", true)
	r.clk.Advance(time.Hour)
	r.prune(10)
	r.clk.Advance(100 * time.Hour)
	release := r.hold(old)
	ctx, cancel := context.WithTimeout(r.ctx, 3*time.Second)
	defer cancel()
	n, err := r.be.Prune(ctx, backend.PruneRequest{Before: r.clk.Now(), KeysBefore: r.clk.Now().Add(-48 * time.Hour), N: 10})
	if err != nil || n != 0 {
		t.Fatalf("beside the held row: %d pruned, %v; want none, at once", n, err)
	}
	release()
	if n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), KeysBefore: r.clk.Now().Add(-48 * time.Hour), N: 10}); err != nil || n != 0 {
		t.Fatalf("once it is free: %d pruned, %v; want no run", n, err)
	}
	if _, err := r.be.Get(r.ctx, workflow.RunRef{Flow: "pr", Key: "k"}); err == nil {
		t.Fatal("once its row is free the key is still kept")
	}
}

// TestPrunesOfReusedKeys (Postgres): four prunes at once over runs of 400 keys,
// each used ten times and ended in mixed order. None waits for another, and
// nothing is left in the end.
func TestPrunesOfReusedKeys(t *testing.T) {
	e := pgOnly(t)
	r := newPruneRig(t, e)
	tmpl := r.done("", false)
	runs := r.loc + "runs"
	const n = 4000
	cloneRun(t, r.s, runs, string(tmpl), n)
	// 400 keys, each used ten times; created and ended in mixed order
	if _, err := r.s.DB().Exec("UPDATE " + runs + " SET key_ref = 'k' || (substr(id,2)::int % 400), created_at = created_at + (hashtext(id) % 1000), ended_at = ended_at + (hashtext(id || 'e') % 1000) WHERE id LIKE 'c%'"); err != nil {
		t.Fatal(err)
	}
	r.clk.Advance(time.Hour)
	before := enginetest.Deadlocks()
	var wg sync.WaitGroup
	for range 4 {
		be := e.Open(t, r.loc, sqlstore.WithClock(r.clk)).Backend()
		wg.Go(func() {
			for range 3 {
				if _, err := be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), N: 500}); err != nil {
					t.Errorf("prune: %v", err)
				}
			}
		})
	}
	wg.Wait()
	if got := enginetest.Deadlocks() - before; got != 0 {
		t.Errorf("%d deadlocks between prunes", got)
	}
	for range 20 { // what the prunes left to each other goes too
		if n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), N: n}); err != nil {
			t.Fatal(err)
		} else if n == 0 {
			break
		}
	}
	var rest int
	if err := r.s.DB().QueryRow("SELECT COUNT(*) FROM " + runs).Scan(&rest); err != nil || rest != 0 {
		t.Fatalf("%d runs are left (%v), want none", rest, err)
	}
}

// claimPr claims one run of the prune tests' flow.
var claimPr = backend.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
	Flows: map[string]backend.ServedFlow{"pr": {Versions: []backend.ServedVersion{{Version: 1}}}}}

// TestPruneAfterAResetOfAnOlderRun: a run ends, its key is used again, and then
// the first is reset and ends after the second. The second, the key's latest,
// is pruned first, and takes the key's side of the first with it.
func TestPruneAfterAResetOfAnOlderRun(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		a := r.done("k", false)
		r.clk.Advance(time.Second)
		r.done("k", false)
		r.clk.Advance(time.Second)
		lease, err := r.be.AcquireForOperator(r.ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.be.Reset(r.ctx, a, lease, journal.ResetRequest{From: journal.FromBody}); err != nil {
			t.Fatal(err)
		}
		got, _, err := r.be.Claim(r.ctx, claimPr)
		if err != nil || len(got) != 1 || got[0].Row.ID != a {
			t.Fatal(len(got), err)
		}
		if _, err := r.be.Settle(r.ctx, got[0].Lease, journal.Settlement{Run: a, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
			t.Fatal(err)
		}
		r.done("other", false) // an unrelated run
		r.clk.Advance(time.Hour)
		if n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), N: 100}); err != nil || n != 3 {
			t.Fatalf("pruned %d, %v; want all 3", n, err)
		}
	})
}
