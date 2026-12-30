package enginetest_test

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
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

// TestAHeldChildStopsNoClaim (Postgres; design 6.5): the child of a dead
// cancelled run is in the hands of another transaction. Every worker still gets
// its own work, and the run ends once the child is free.
func TestAHeldChildStopsNoClaim(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	p := r.running(nil)
	putChildCall(t, r.ctx, r.be, p, "c#0", journal.KindCall)
	kid := childRun(p, "c#0", "kid", 0, 0)
	if _, err := r.be.Create(r.ctx, kid); err != nil {
		t.Fatal(err)
	}
	k := claimID(t, r.ctx, r.be, kid.ID)[kid.ID]
	if _, err := r.be.Cancel(r.ctx, p.Row.ID); err != nil {
		t.Fatal(err)
	}
	r.clk.Advance(50 * time.Second)
	if _, err := r.be.Renew(r.ctx, kid.ID, k.Lease, 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	r.clk.Advance(20 * time.Second) // p dead, kid live
	due := planRun()
	if _, err := r.be.Create(r.ctx, due); err != nil {
		t.Fatal(err)
	}
	release := holdRow(t, r.s.DB(), r.loc+"runs", kid.ID)
	for i := range 3 {
		ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
		at := time.Now()
		cs, _, err := e.Open(t, r.loc, sqlstore.WithClock(r.clk)).Backend().Claim(ctx, planClaim(5))
		cancel()
		if err != nil || (i == 0) != (len(cs) == 1) {
			t.Fatalf("claim %d beside the held child: %d runs, %v; want the due run, once", i+1, len(cs), err)
		}
		if d := time.Since(at); d > 5*time.Second { // half its time, were the wait for the row not cut short
			t.Fatalf("claim %d took %v", i+1, d)
		}
	}
	release()
	r.clk.Advance(2 * time.Minute)
	if cs := r.other(1); len(cs) != 1 || r.status(p.Row.ID) != journal.RunCancelled {
		t.Fatalf("once the child is free the claim answers %+v, want the dead run cancelled", cs)
	}
}

// TestABadGroupEndStopsNoClaim: a dead cancelled run is the last open child of a
// group whose saved ends do not decode. Its end is tried again later; the claims
// go on.
func TestABadGroupEndStopsNoClaim(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		p := r.running(nil)
		putChildCall(t, r.ctx, r.be, p, "m#0", journal.KindSpawn)
		a, b := childRun(p, "m#0", "a", 2, 0), childRun(p, "m#0", "b", 2, 1)
		if _, err := r.be.Create(r.ctx, a, b); err != nil {
			t.Fatal(err)
		}
		got := claimID(t, r.ctx, r.be, a.ID, b.ID)
		s := doneSettle
		s.Run = a.ID
		if _, err := r.be.Settle(r.ctx, got[a.ID].Lease, s); err != nil {
			t.Fatal(err)
		}
		if _, err := r.be.Settle(r.ctx, p.Lease, journal.Settlement{Run: p.Row.ID, Status: journal.RunWaiting}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.be.Cancel(r.ctx, b.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := r.s.DB().Exec("UPDATE "+strings.TrimSuffix(runsTable(e, r.loc), "runs")+"group_ends SET data = "+ph(e, 1), []byte("not json")); err != nil {
			t.Fatal(err)
		}
		r.clk.Advance(2 * time.Minute)
		due := planRun()
		if _, err := r.be.Create(r.ctx, due); err != nil {
			t.Fatal(err)
		}
		for range 3 {
			cs, _, err := r.be.Claim(r.ctx, planClaim(5))
			if err != nil {
				t.Errorf("claim: %d runs, %v", len(cs), err)
			}
			r.clk.Advance(2 * time.Minute)
		}
		if got := r.status(due.ID); got != journal.RunRunning {
			t.Errorf("the healthy due run is %s after 3 claims", got)
		}
	})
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
	n, err := r.be.Prune(ctx, engine.PruneRequest{Before: r.clk.Now(), N: 10})
	if err != nil || n != 0 {
		t.Fatalf("beside the held row: %d pruned, %v; want none, at once", n, err)
	}
	release()
	if n, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: r.clk.Now(), N: 10}); err != nil || n != 2 {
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
	n, err := r.be.Prune(ctx, engine.PruneRequest{Before: r.clk.Now(), KeysBefore: r.clk.Now().Add(-48 * time.Hour), N: 10})
	if err != nil || n != 0 {
		t.Fatalf("beside the held row: %d pruned, %v; want none, at once", n, err)
	}
	release()
	if n, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: r.clk.Now(), KeysBefore: r.clk.Now().Add(-48 * time.Hour), N: 10}); err != nil || n != 0 {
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
	time.Sleep(statsLag)
	if got := countDeadlocks(t, r.ctx, r.s.DB()) - before; got != 0 {
		t.Errorf("%d deadlocks between prunes", got)
	}
	for range 20 { // what the prunes left to each other goes too
		if n, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: r.clk.Now(), N: n}); err != nil {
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

// TestRenewalLeavesAFullPoolInTime (SQLite; design 6.5): the app holds the only
// connection of the pool it shares with the store. A renewal, or a read, that
// waits for it ends with its own ctx.
func TestRenewalLeavesAFullPoolInTime(t *testing.T) {
	e := enginetest.SQLite()
	r := newDeadRig(t, e)
	c := r.running(nil)
	r.s.DB().SetMaxOpenConns(1)
	conn, err := r.s.DB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(4*time.Second, func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	at := time.Now()
	_, err = r.be.Renew(ctx, c.Row.ID, c.Lease, time.Minute)
	if d := time.Since(at); d > time.Second {
		t.Fatalf("a renewal with a 200 ms deadline came back after %v: %v", d, err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel2()
	at = time.Now()
	if _, err := r.be.Get(ctx2, workflow.RunRef{ID: c.Row.ID}); err == nil || time.Since(at) > time.Second {
		t.Fatalf("a read with a 200 ms deadline came back after %v: %v", time.Since(at), err)
	}
}

// TestResetLocksBelowARunningChild (Postgres; design 6.5): a running child is
// locked before the run being reset. An ended run below it is only read, so the
// reset does not wait for the write that holds it.
func TestResetLocksBelowARunningChild(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	p := r.running(nil)
	putChildCall(t, r.ctx, r.be, p, "c#0", journal.KindCall)
	kid := childRun(p, "c#0", "kid", 0, 0)
	if _, err := r.be.Create(r.ctx, kid); err != nil {
		t.Fatal(err)
	}
	k := claimID(t, r.ctx, r.be, kid.ID)[kid.ID]
	putChildCall(t, r.ctx, r.be, k, "g#0", journal.KindCall)
	low := childRun(k, "g#0", "low", 0, 0)
	if _, err := r.be.Create(r.ctx, low); err != nil {
		t.Fatal(err)
	}
	l := claimID(t, r.ctx, r.be, low.ID)[low.ID]
	s := doneSettle
	s.Run = low.ID
	if _, err := r.be.Settle(r.ctx, l.Lease, s); err != nil {
		t.Fatal(err)
	}
	if _, err := r.be.Settle(r.ctx, p.Lease, journal.Settlement{Run: p.Row.ID, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}}); err != nil {
		t.Fatal(err)
	}
	lease, err := r.be.AcquireForOperator(r.ctx, p.Row.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer holdRow(t, r.s.DB(), r.loc+"runs", low.ID)()
	release := holdRow(t, r.s.DB(), r.loc+"runs", kid.ID)
	defer release()
	ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := r.be.Reset(ctx, p.Row.ID, lease, journal.ResetRequest{From: journal.FromStart, Now: r.clk.Now()})
		done <- err
	}()
	time.Sleep(time.Second)
	select {
	case err := <-done:
		t.Fatalf("the reset did not wait for the running child: %v", err)
	default:
	}
	root := heldRow(t, r.s.DB(), r.loc+"runs", p.Row.ID)
	release()
	if err := <-done; err != nil {
		t.Errorf("with only the ended grandchild in other hands: %v", err)
	}
	if root {
		t.Error("the reset waits for the running child with the root locked")
	}
}

// TestAdmitLocksTheSubtreeFirst (Postgres; design 6.5): a refused admission of a
// run asked to cancel ends it, and its children are locked before it.
func TestAdmitLocksTheSubtreeFirst(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	if err := r.be.SetLimit(r.ctx, "lim", engine.Max(0)); err != nil {
		t.Fatal(err)
	}
	p := r.running(nil)
	putChildCall(t, r.ctx, r.be, p, "c#0", journal.KindCall)
	kid := childRun(p, "c#0", "kid", 0, 0)
	if _, err := r.be.Create(r.ctx, kid); err != nil {
		t.Fatal(err)
	}
	if _, err := r.be.Cancel(r.ctx, p.Row.ID); err != nil {
		t.Fatal(err)
	}
	release := holdRow(t, r.s.DB(), r.loc+"runs", kid.ID)
	done := make(chan error, 1)
	go func() {
		_, _, err := r.be.Admit(r.ctx, engine.Admission{Run: p.Row.ID, Lease: p.Lease, Keys: []journal.LimitKey{{Key: "lim", Max: 1}}})
		done <- err
	}()
	time.Sleep(time.Second)
	root := heldRow(t, r.s.DB(), r.loc+"runs", p.Row.ID)
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if root {
		t.Errorf("Admit waits for the child with the run locked")
	}
}

// claimPr claims one run of the prune tests' flow.
var claimPr = engine.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
	Flows: map[string]engine.ServedFlow{"pr": {Versions: []engine.ServedVersion{{Version: 1}}}}}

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
		if n, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: r.clk.Now(), N: 100}); err != nil || n != 3 {
			t.Fatalf("pruned %d, %v; want all 3", n, err)
		}
	})
}

// TestAWideDeadFamilyEnds (design 6.5): a dead cancelled run has more children
// than one claim can end in its time. Each claim keeps what it did and still
// hands out the worker's own run, and every end is answered once.
func TestAWideDeadFamilyEnds(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		const n = 2000
		p := r.running(nil)
		putChildCall(t, r.ctx, r.be, p, "m#0", journal.KindSpawn)
		var kids []engine.NewRun
		for i := range n {
			k := childRun(p, "m#0", "k"+strconv.Itoa(i), n, i)
			k.Flow = "kids"
			kids = append(kids, k)
		}
		kids[7].Parent.Detached = true // it outlives the run
		if _, err := r.be.Create(r.ctx, kids...); err != nil {
			t.Fatal(err)
		}
		if _, err := r.be.Cancel(r.ctx, p.Row.ID); err != nil {
			t.Fatal(err)
		}
		r.clk.Advance(2 * time.Minute)
		ended := map[workflow.RunID]int{}
		for i := 0; r.status(p.Row.ID) == journal.RunRunning; i++ {
			due := planRun()
			if _, err := r.be.Create(r.ctx, due); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(r.ctx, 6*time.Second)
			cs, changes, err := r.be.Claim(ctx, planClaim(1))
			cancel()
			if err != nil || len(cs) != 1 || cs[0].Row.ID != due.ID {
				t.Fatalf("claim %d: %d runs, %v; want the due one", i+1, len(cs), err)
			}
			if len(changes) == 0 {
				t.Fatalf("claim %d ended nothing, after %d ends", i+1, len(ended))
			}
			for _, c := range changes {
				ended[c.Run]++
			}
		}
		for id, k := range ended {
			if k != 1 {
				t.Fatalf("the end of %s was answered %d times", id, k)
			}
		}
		if len(ended) != n || ended[p.Row.ID] != 1 || r.status(kids[7].ID) != journal.RunQueued {
			t.Fatalf("%d ends answered, the detached child is %s; want %d and queued", len(ended), r.status(kids[7].ID), n)
		}
	})
}

// TestClaimAndPruneReadNoBacklog (design 6.9): 30,000 runs due, or ended, at one
// moment, with fresh statistics. The claim's and the prune's query take their
// few from the index, sorted by it, and scan nothing.
func TestClaimAndPruneReadNoBacklog(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		tmpl := r.done("", false)
		runs := runsTable(e, r.loc)
		cloneRun(t, r.s, runs, string(tmpl), 30000)
		db := r.s.DB()
		exec := func(q string) {
			t.Helper()
			if _, err := db.Exec(q); err != nil {
				t.Fatal(err)
			}
		}
		plan := func(what, q string) {
			t.Helper()
			pre := "EXPLAIN QUERY PLAN "
			if e.Name == "postgres" {
				pre = "EXPLAIN "
			}
			rows, err := db.Query(pre + q)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			cols, _ := rows.Columns()
			var text []string
			for rows.Next() {
				v := make([]any, len(cols))
				for i := range v {
					v[i] = new(sql.NullString)
				}
				if err := rows.Scan(v...); err != nil {
					t.Fatal(err)
				}
				text = append(text, v[len(v)-1].(*sql.NullString).String)
			}
			all := strings.Join(text, "\n")
			for _, bad := range []string{"Sort", "Seq Scan", "TEMP B-TREE", "SCAN"} {
				if strings.Contains(all, bad) {
					t.Errorf("%s: %s in its plan:\n%s", what, bad, all)
					return
				}
			}
		}
		fresh := func() {
			t.Helper()
			if e.Name == "postgres" {
				exec("VACUUM ANALYZE " + runs)
				return
			}
			exec("ANALYZE")
			db.SetMaxIdleConns(0) // a connection reads the statistics when it opens
			db.SetMaxIdleConns(2)
		}
		far := strconv.FormatInt(r.clk.Now().Add(time.Hour).UnixNano(), 10)
		fresh()
		plan("prune", "SELECT id, parent, made_by, keep_key, library, key_ref, ended_at FROM "+runs+" WHERE pruned = 0 AND status = 'done' AND prune_wait IS NULL AND ended_at > 0 AND ended_at < "+far+" ORDER BY prune_wait, ended_at, id LIMIT 500")
		plan("prune of old generations", "SELECT id, old_gen FROM "+runs+" WHERE old_gen >= 0 AND old_gen < "+far+" AND (old_gen > 0 OR id > '') ORDER BY old_gen, id LIMIT 500")
		exec("UPDATE " + runs + " SET status = 'queued', claim_at = ended_at, wake_at = ended_at WHERE id LIKE 'c%'")
		fresh()
		var needs string
		if err := db.QueryRow("SELECT needs FROM " + runs + " LIMIT 1").Scan(&needs); err != nil {
			t.Fatal(err)
		}
		plan("claim", "SELECT id, claim_at FROM "+runs+" WHERE queue = '' AND needs = '"+needs+"' AND flow = 'pr' AND rank = 0 AND pin = 1 AND claim_at <= "+far+" ORDER BY claim_at, id LIMIT 9")
	})
}
