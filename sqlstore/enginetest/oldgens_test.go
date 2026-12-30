package enginetest_test

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// claimed is the next pass of a flow's run.
func (r *pruneRig) claimed(flow string) backend.Claimed {
	r.t.Helper()
	got, _, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{flow: {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(got) != 1 {
		r.t.Fatalf("claim of %s: %d runs, %v", flow, len(got), err)
	}
	return got[0]
}

func (r *pruneRig) settled(c backend.Claimed, s journal.Settlement) {
	r.t.Helper()
	s.Run = c.Row.ID
	if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
		r.t.Fatal(err)
	}
}

// thinnable is a run of flow whose first generation spawned a child, done, and
// ended by continuing.
func (r *pruneRig) thinnable(flow string) (run, child workflow.RunID) {
	r.t.Helper()
	cs, err := r.be.Create(r.ctx, backend.NewRun{ID: journal.NewRunID(), Flow: flow, Instance: journal.NewInstanceID(), Input: []byte(`{}`), InputFP: "sha256:" + flow,
		Codec: "json", KeyHash: "sha256", Version: 1})
	if err != nil {
		r.t.Fatal(err)
	}
	c := r.claimed(flow)
	if err := r.be.Put(r.ctx, c.Row.ID, c.Lease, journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindSpawn, Action: flow + "-kid", Status: journal.StatusWaiting, Attempt: 1}); err != nil {
		r.t.Fatal(err)
	}
	at := journal.Address{Instance: c.Row.Instance, Attempt: 1, Key: "pay#0"}
	kids, err := r.be.Create(r.ctx, backend.NewRun{ID: journal.NewRunID(), Flow: flow + "-kid", Key: "kid", LibraryKey: true, Instance: journal.NewInstanceID(), Input: []byte(`{}`),
		InputFP: "sha256:kid", Codec: "json", KeyHash: "sha256", Version: 1, ParentLease: c.Lease, MadeBy: c.Row.ID,
		Parent: &journal.Parent{Run: c.Row.ID, Address: at.String(), Identity: "kid", Size: 1}})
	if err != nil {
		r.t.Fatal(err)
	}
	r.settled(r.claimed(flow+"-kid"), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	r.settled(c, journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`{}`), Codec: journal.JSONCodec, Instance: journal.NewInstanceID()}})
	return cs[0].ID, kids[0].ID
}

func (r *pruneRig) lines(id workflow.RunID) (n int) {
	r.t.Helper()
	v, err := r.be.View(r.ctx, id)
	if err != nil {
		r.t.Fatal(err)
	}
	for _, s := range v.Past {
		if s.Pruned != nil {
			n++
		}
	}
	return n
}

// TestAnOldGenerationLeavesNoRows: what a pruned generation kept in rows of its
// own is deleted, its records and its groups, and no prune reads the run again.
func TestAnOldGenerationLeavesNoRows(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		id, _ := r.thinnable("og")
		runs := runsTable(e, r.loc)
		rows := func(table, where string) int {
			return r.count("SELECT COUNT(*) FROM " + strings.TrimSuffix(runs, "runs") + table + " WHERE " + where + " = '" + string(id) + "'")
		}
		if rows("records", "run") == 0 || rows("groups", "parent") != 1 || r.count("SELECT COUNT(*) FROM "+runs+" WHERE old_gen > 0") != 1 {
			t.Fatal("the generation that ended has no rows to prune: the test shows nothing")
		}
		r.clk.Advance(time.Hour)
		if n := r.prune(10); n != 1 || r.lines(id) != 1 {
			t.Fatalf("pruned %d runs and left %d lines, want the child and one line", n, r.lines(id))
		}
		for table, col := range map[string]string{"records": "run", "groups": "parent", "group_parts": "parent", "group_ends": "parent"} {
			if n := rows(table, col); n != 0 {
				t.Errorf("%d rows of the pruned generation are left in %s", n, table)
			}
		}
		if n := r.count("SELECT COUNT(*) FROM " + runs + " WHERE old_gen > 0"); n != 0 {
			t.Errorf("%d runs still say they have an old generation", n)
		}
	})
}

// TestAPruneOfOldGenerationsWaitsForNoRow (Postgres): a run, or a child to let
// go, that another write holds is left whole for the next prune, and the others
// are pruned.
func TestAPruneOfOldGenerationsWaitsForNoRow(t *testing.T) {
	r := newPruneRig(t, pgOnly(t))
	a, _ := r.thinnable("oga")
	b, kid := r.thinnable("ogb")
	c, _ := r.thinnable("ogc")
	d, _ := r.thinnable("ogd")
	e, _ := r.thinnable("oge")
	r.clk.Advance(time.Hour)
	releaseRuns, releaseGroup, releasePart := r.hold(a, kid), r.holdGroup("groups", d), r.holdGroup("group_parts", e)
	release := func() { releaseRuns(); releaseGroup(); releasePart() }
	defer release() // again is no harm
	done := make(chan error, 1)
	go func() {
		_, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), N: 10})
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		release()
		t.Fatal("the prune waits for a row another write holds")
	}
	if la, lb, lc, ld, le := r.lines(a), r.lines(b), r.lines(c), r.lines(d), r.lines(e); la+lb+ld+le != 0 || lc != 1 {
		t.Fatalf("with its run, child, group and part held the runs have %d, %d, %d and %d lines, and the free one %d; want 0 and 1", la, lb, ld, le, lc)
	}
	release()
	r.prune(10)
	for _, id := range []workflow.RunID{a, b, d, e} {
		if n := r.lines(id); n != 1 {
			t.Errorf("the next prune left run %s %d lines, want 1", id, n)
		}
	}
}

// holdGroup locks a run's rows of a group table, as the end of a child does.
func (r *pruneRig) holdGroup(table string, run workflow.RunID) (release func()) {
	r.t.Helper()
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := tx.ExecContext(r.ctx, "SELECT 1 FROM "+r.loc+table+" WHERE parent = $1 FOR UPDATE", string(run)); err != nil {
		r.t.Fatal(err)
	}
	return func() { _ = tx.Rollback() }
}

// TestOneBadRunStopsNoPrune: a run whose old generation cannot be pruned is
// passed over: the others are pruned, and so are whole runs.
func TestOneBadRunStopsNoPrune(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		bad, _ := r.thinnable("oga")
		good, _ := r.thinnable("ogb")
		r.clk.Advance(time.Hour)
		ended := r.done("", false)
		if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+runsTable(e, r.loc)+" SET state = '{' WHERE id = '"+string(bad)+"'"); err != nil {
			t.Fatal(err)
		}
		r.clk.Advance(time.Hour)
		if n := r.prune(10); n != 2 || r.lines(good) != 1 {
			t.Fatalf("beside a run nobody can read the prune took %d runs and left %d lines, want the let-go child and %s, and 1", n, r.lines(good), ended)
		}
		if n := r.count("SELECT COUNT(*) FROM " + runsTable(e, r.loc) + " WHERE id = '" + string(bad) + "' AND old_gen > " + strconv.FormatInt(r.clk.Now().UnixNano(), 10)); n != 1 {
			t.Fatal("the next prune tries that run first again")
		}
	})
}

// TestARunThatMustStayIsNotReadByEveryPrune: a run whose old generation has a
// child nobody ended is off the prune's index for a while, and back on it later.
func TestARunThatMustStayIsNotReadByEveryPrune(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		id, kid := r.thinnable("og")
		set := func(status string) {
			t.Helper()
			if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+runsTable(e, r.loc)+" SET status = '"+status+"' WHERE id = '"+string(kid)+"'"); err != nil {
				t.Fatal(err)
			}
		}
		due := func() int {
			t.Helper()
			return r.count("SELECT COUNT(*) FROM " + runsTable(e, r.loc) + " WHERE old_gen < " + strconv.FormatInt(r.clk.Now().UnixNano(), 10))
		}
		set("failed")
		r.clk.Advance(8 * time.Hour)
		if due() != 1 {
			t.Fatal("the run is not on the index: the test shows nothing")
		}
		r.prune(10)
		if r.lines(id) != 0 || due() != 0 {
			t.Fatalf("a prune left %d lines and %d runs to read again at once, want 0 and 0", r.lines(id), due())
		}
		set("done")
		r.clk.Advance(61 * time.Minute) // an eighth of its age later
		r.prune(10)
		if n := r.lines(id); n != 1 {
			t.Fatalf("%d lines once its child ended and it was looked at again, want 1", n)
		}
	})
}
