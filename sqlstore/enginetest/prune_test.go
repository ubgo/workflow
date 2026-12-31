package enginetest_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestPruneForgetsKeptKeysAfterTheWindow: a pruned run's kept key names it
// for the kept-keys window only; after that Prune deletes
// its row and the key starts a new run (once, the rows of kept keys were kept for ever).
func TestPruneForgetsKeptKeysAfterTheWindow(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		old := r.done("acct-1", true)
		r.clk.Advance(time.Hour)
		if got := r.prune(10); got != 1 {
			t.Fatalf("prune took %d runs, want the kept run", got)
		}
		row, err := r.be.Get(r.ctx, workflow.RunRef{Flow: "pr", Key: "acct-1"})
		if err != nil || row.ID != old || row.Status != journal.RunDone {
			t.Fatalf("the kept key inside its window: %s %s, %v; want run %s done", row.ID, row.Status, err, old)
		}
		r.clk.Advance(48 * time.Hour)
		if got := r.prune(10); got != 0 {
			t.Fatalf("prune past the window answers %d, want 0: a forgotten key is no run", got)
		}
		if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: old}); err == nil {
			t.Fatalf("run %s is still kept past the kept-keys window", old)
		}
		if next := r.done("acct-1", true); next == old {
			t.Fatalf("the key past its window still names run %s", old)
		}
	})
}

// TestPruneBoundsRunsAndKeysApart: N bounds the runs of one prune and, by
// itself, the kept keys it forgets; its answer counts the runs.
func TestPruneBoundsRunsAndKeysApart(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		for _, k := range []string{"a", "b", "c"} {
			r.done(k, true)
		}
		r.clk.Advance(time.Hour)
		if got := r.prune(10); got != 3 {
			t.Fatalf("pruned %d runs, want 3", got)
		}
		r.clk.Advance(72 * time.Hour)
		for range 3 {
			r.done("", false)
		}
		r.clk.Advance(time.Hour)
		for i, want := range []struct{ runs, rows int }{{2, 2}, {1, 0}, {0, 0}} { // rows: what is left of 3 runs and 3 keys
			got := r.prune(2)
			var rows int
			if err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+e.Table(r.loc, "runs")).Scan(&rows); err != nil {
				t.Fatal(err)
			}
			if got != want.runs || rows != want.rows {
				t.Fatalf("prune %d of at most 2: answers %d and leaves %d rows, want %d and %d", i+1, got, rows, want.runs, want.rows)
			}
		}
	})
}

// TestMeasurePruneWalksNoKeptRows: Prune reads final runs through the index
// (pruned, status, ended_at), so the kept keys pruned already and failed runs,
// however many, add nothing to a prune's cost. Measured at 100,000 rows with
// WFTEST_MEASURE set.
func TestMeasurePruneWalksNoKeptRows(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		table := e.Table(r.loc, "runs")
		tmpl := r.done("tmpl", true)
		r.clk.Advance(time.Hour)
		if got := r.prune(10); got != 1 {
			t.Fatalf("prune of the template: %d", got)
		}
		measure := func() time.Duration {
			const k = 10
			var total time.Duration
			for range k {
				r.done("", false)
				r.clk.Advance(time.Second)
				began := time.Now()
				if got := r.prune(1); got != 1 {
					t.Fatalf("prune took %d runs, want 1", got)
				}
				total += time.Since(began)
			}
			return total / k
		}
		base := measure()
		n := scaleN()
		cloneRun(t, r.s, table, string(tmpl), n) // n more pruned kept rows
		backlog := measure()
		t.Logf("one prune: %s beside one pruned kept row, %s beside %d", base.Round(time.Microsecond), backlog.Round(time.Microsecond), n+1)
		if backlog > 10*base+50*time.Millisecond {
			t.Fatalf("a prune beside %d pruned kept rows took %s, against %s beside one", n+1, backlog, base)
		}
	})
}

// TestPruneKeepsARunWithNoEndTime: a final run whose stored end time is
// unknown (0) is never pruned, whatever the cut-off (backend.Pruner: fail
// safe, a row whose end is unknown stays). An end of 0 sorts before every
// cut-off, so without the guard it would be the first row taken.
func TestPruneKeepsARunWithNoEndTime(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		id := r.done("", false)
		if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+e.Table(r.loc, "runs")+" SET ended_at = 0 WHERE id = '"+string(id)+"'"); err != nil {
			t.Fatal(err)
		}
		r.clk.Advance(1000 * time.Hour)
		if got := r.prune(10); got != 0 {
			t.Fatalf("prune took %d runs, want none: run %s has no end time", got, id)
		}
		if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); err != nil {
			t.Fatalf("run %s with no end time is gone: %v", id, err)
		}
	})
}

// TestPruneKeepsAChildUntilItsParentMayGo: children
// that ended before the cut-off stay while their parent ended at or after it,
// however often Prune runs, and go once the cut-off passes the parent's end.
// Beside them a run with no parent is taken at once and counted once.
func TestPruneKeepsAChildUntilItsParentMayGo(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		free := r.done("", false)
		r.clk.Advance(time.Second)
		kids := []workflow.RunID{r.done("", false), r.done("", false), r.done("", false)}
		r.clk.Advance(time.Hour)
		parent := r.done("", false)
		for _, k := range kids {
			r.childOf(parent, k)
		}
		at := r.clk.Now() // the parent ended now: not before the cut-off
		gone := func(id workflow.RunID) bool {
			_, err := r.be.Get(r.ctx, workflow.RunRef{ID: id})
			return err != nil
		}
		for i, want := range []int{1, 0, 0} {
			if got, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: at, N: 10}); err != nil || got != want {
				t.Fatalf("prune %d at the parent's end took %d runs (%v), want %d", i+1, got, err, want)
			}
		}
		if !gone(free) || gone(parent) || gone(kids[0]) || gone(kids[1]) || gone(kids[2]) {
			t.Fatal("prune at the parent's end: want the run with no parent gone, and the family kept")
		}
		if got, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: at.Add(time.Second), N: 10}); err != nil || got != 4 {
			t.Fatalf("prune past the parent's end took %d runs (%v), want the family of 4", got, err)
		}
	})
}

// TestPruneCountsEachRunOnce: a prune of n runs that passes over children of
// a live parent on its way still takes n runs, each once.
func TestPruneCountsEachRunOnce(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		a := r.done("", false)
		r.clk.Advance(time.Second)
		kid := r.done("", false)
		r.clk.Advance(time.Second)
		b := r.done("", false)
		live := r.create("plan")
		r.childOf(live, kid)
		r.clk.Advance(time.Hour)
		if got := r.prune(2); got != 2 {
			t.Fatalf("prune took %d runs, want 2", got)
		}
		for id, want := range map[workflow.RunID]bool{a: false, b: false, kid: true} {
			if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); (err == nil) != want {
				t.Errorf("run %s there: %v, want %v", id, err == nil, want)
			}
		}
	})
}

// TestPruneGoesFromTheRoot: in a family of three
// generations, where the grandchild ended first and the root last, prunes of
// one run at a time take the root, then its child, then the grandchild. The
// marks of all are made and answered in whatever step reads them, so none is
// left behind.
func TestPruneGoesFromTheRoot(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		var ids []workflow.RunID // the grandchild first
		for range 3 {
			ids = append(ids, r.done("", false))
			r.clk.Advance(time.Second)
		}
		r.childOf(ids[1], ids[0])
		r.childOf(ids[2], ids[1])
		r.clk.Advance(time.Hour)
		for i := 2; i >= 0; i-- {
			if got := r.prune(1); got != 1 {
				t.Fatalf("prune took %d runs, want 1", got)
			}
			for k, id := range ids {
				if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); (err == nil) != (k < i) {
					t.Fatalf("after %d prunes run %d of the family is there: %v", 3-i, k, err == nil)
				}
			}
		}
	})
}

// TestMadeKeyOutlivesItsMaker: the kept key of a run
// that another run made is not forgotten while its maker exists, nor until the
// maker's end is before KeysBefore, whichever of the two is pruned first and
// though the maker was pruned before the key's run ended.
func TestMadeKeyOutlivesItsMaker(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for _, makerFirst := range []bool{false, true} {
			r := newPruneRig(t, e)
			live := planRun()
			r.add(live)
			nr := planRun()
			nr.Flow, nr.Key, nr.KeepKey, nr.MadeBy = "made", "order-9", true, live.ID
			r.add(nr)
			end := func(id workflow.RunID) {
				t.Helper()
				if _, err := r.be.Cancel(r.ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			prune := func(keys time.Time) {
				t.Helper()
				if _, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), KeysBefore: keys, N: 10}); err != nil {
					t.Fatal(err)
				}
			}
			known := func() bool {
				_, err := r.be.Get(r.ctx, workflow.RunRef{Flow: "made", Key: "order-9"})
				return err == nil
			}
			first, second := nr.ID, live.ID
			if makerFirst {
				first, second = second, first
			}
			end(first)
			firstEnd := r.clk.Now()
			r.clk.Advance(time.Hour)
			prune(r.clk.Now())
			if !known() {
				t.Fatalf("maker first %v: the key is forgotten while one of the two still lives", makerFirst)
			}
			end(second)
			secondEnd := r.clk.Now()
			r.clk.Advance(time.Hour)
			prune(firstEnd.Add(time.Minute))
			if !known() {
				t.Fatalf("maker first %v: the key is forgotten though the later of the two ends is after KeysBefore", makerFirst)
			}
			prune(secondEnd.Add(time.Minute))
			if known() {
				t.Fatalf("maker first %v: the key is still known after both ends are before KeysBefore", makerFirst)
			}
		}
	})
}

var pwKid = workflow.Define("pw-kid", func(ctx workflow.Ctx, i int) (int, error) { return i, nil })

var pwParent = workflow.Define("pw-parent", func(ctx workflow.Ctx, i int) (int, error) {
	if _, err := workflow.Call(ctx, "kid", pwKid, i); err != nil {
		return 0, err
	}
	return i, workflow.Sleep(ctx, "long", time.Hour) // stays live
})

// TestPruneMarksChildrenOfLiveParentsOnce: a final child whose parent is
// live is not pruned, and Prune marks it so its scan never reads it again;
// when the parent ends, the child is pruned with it:
// otherwise every prune reads every such child again. With
// WFTEST_MEASURE set, a prune beside 100,000 marked children is timed.
func TestPruneMarksChildrenOfLiveParentsOnce(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		be := s.Backend()
		table := e.Table(loc, "runs")
		eng := engine.New(be, engine.Poll(20*time.Millisecond), engine.Node("pw"))
		startWorker(t, ctx, eng, pwParent, pwKid)
		p, err := pwParent.Start(ctx, eng, 5)
		if err != nil {
			t.Fatal(err)
		}
		var kid string
		until(t, ctx, "the child to end and the parent to wait", func() bool {
			_ = s.DB().QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE flow = 'pw-kid' AND status = 'done'").Scan(&kid)
			row, err := eng.Get(ctx, p.Ref())
			return kid != "" && err == nil && row.Status == journal.RunWaiting
		})
		later := time.Now().Add(time.Hour)
		if n, err := be.Prune(ctx, backend.PruneRequest{Before: later, N: 10}); err != nil || n != 0 {
			t.Fatalf("prune beside a live parent took %d runs (%v), want none", n, err)
		}
		marked := func() int {
			var c int
			if err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE prune_wait IS NOT NULL").Scan(&c); err != nil {
				t.Fatal(err)
			}
			return c
		}
		if got := marked(); got != 1 {
			t.Fatalf("%d runs marked to wait for their parent, want the child", got)
		}
		if os.Getenv(envMeasure) != "" {
			n := scaleN()
			cloneRun(t, s, table, kid, n)
			if _, err := s.DB().ExecContext(ctx, "UPDATE "+table+" SET prune_wait = 9223372036854775807 WHERE flow = 'pw-kid'"); err != nil {
				t.Fatal(err)
			}
			const k = 10
			var total time.Duration
			for range k {
				began := time.Now()
				if got, err := be.Prune(ctx, backend.PruneRequest{Before: later, N: 1}); err != nil || got != 0 {
					t.Fatalf("prune: %d, %v", got, err)
				}
				total += time.Since(began)
			}
			t.Logf("one prune beside %d children of a live parent: %s", n+1, (total / k).Round(time.Microsecond))
			if _, err := s.DB().ExecContext(ctx, "DELETE FROM "+table+" WHERE flow = 'pw-kid' AND id <> "+ph(e, 1), kid); err != nil {
				t.Fatal(err)
			}
		}
		if err := eng.Cancel(ctx, p.Ref()); err != nil {
			t.Fatal(err)
		}
		until(t, ctx, "the parent to end", func() bool {
			row, err := eng.Get(ctx, p.Ref())
			return err == nil && row.Status == journal.RunCancelled
		})
		if n, err := be.Prune(ctx, backend.PruneRequest{Before: later, N: 10}); err != nil || n != 2 {
			t.Fatalf("prune after the parent ended took %d runs (%v), want the parent and the child", n, err)
		}
	})
}

// TestPruneBesideManyChildrenMakesProgress: the first prune
// beside thousands of ended children of a live parent takes the one run it
// may, and marks the children in short transactions of a bounded size, so a
// call that is cut off keeps what it marked and the parent's row is never
// held for long. The parent goes first, and a prune cut off right after it is
// finished by the next, which takes the children.
func TestPruneBesideManyChildrenMakesProgress(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const n = 2600
		r := newPruneRig(t, e)
		table := e.Table(r.loc, "runs")
		kid := r.done("", false)
		parent := planRun()
		r.add(parent)
		r.childOf(parent.ID, kid)
		cloneRun(t, r.s, table, string(kid), n)
		r.clk.Advance(time.Hour)
		free := r.done("", false)
		r.clk.Advance(time.Hour)
		if got := r.prune(1); got != 1 {
			t.Fatalf("prune took %d runs, want the one with no parent", got)
		}
		if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: free}); err == nil {
			t.Fatal("the run with no parent is still there")
		}
		var marked int
		if err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+table+" WHERE prune_wait = 1").Scan(&marked); err != nil || marked != n+1 {
			t.Fatalf("%d children marked (%v), want %d", marked, err, n+1)
		}
		if e.Name == "postgres" { // a row's xmin is the transaction that wrote it
			var most int
			if err := r.s.DB().QueryRowContext(r.ctx, "SELECT MAX(c) FROM (SELECT COUNT(*) AS c FROM "+table+" WHERE prune_wait = 1 GROUP BY xmin::text) x").Scan(&most); err != nil || most > 1000 {
				t.Fatalf("one transaction marked %d children (%v), want at most 1000", most, err)
			}
		}
		if _, err := r.be.Cancel(r.ctx, parent.ID); err != nil {
			t.Fatal(err)
		}
		r.clk.Advance(time.Hour)
		if got, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), N: 1}); err != nil || got != 1 { // as one cut off right after the parent
			t.Fatalf("a prune of 1 took %d runs (%v)", got, err)
		}
		if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: parent.ID}); err == nil {
			t.Fatal("a child went before its parent")
		}
		left := func() (gone int) {
			if err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+e.Table(r.loc, "gone")).Scan(&gone); err != nil {
				t.Fatal(err)
			}
			return gone
		}
		if got := left(); got != 1 {
			t.Fatalf("%d pruned runs noted that others wait for, want the parent", got)
		}
		if got := r.prune(10000); got != n+1 {
			t.Fatalf("the next prune took %d runs, want the parent's children, %d", got, n+1)
		}
		if got := left(); got != 0 {
			t.Fatalf("%d notes of pruned runs left, want none", got)
		}
	})
}

// TestPruneOfAnOldKeyIsBounded: a key that named thousands of
// ended runs costs a prune of them, and a Get by the key, no more than runs
// with no such history. On Postgres the rows read say so. When the prune takes the
// latest run of the key, the others lose the key, and are read for that once.
func TestPruneOfAnOldKeyIsBounded(t *testing.T) {
	const old = 20000
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		prune := func(key string) (took time.Duration, rows, last int64) {
			r := newPruneRig(t, e)
			tmpl := r.done(key, false)
			table := e.Table(r.loc, "runs")
			exec := func(q string, args ...any) {
				t.Helper()
				if _, err := r.s.DB().ExecContext(r.ctx, q, args...); err != nil {
					t.Fatal(err)
				}
			}
			cloneRun(t, r.s, table, string(tmpl), old)
			if key != "" { // cloneRun copies no key
				exec("UPDATE "+table+" SET key_ref = (SELECT key_ref FROM "+table+" WHERE id = "+ph(e, 1)+")", string(tmpl))
			}
			read := func() int64 { return 0 }
			if e.Name == "postgres" {
				r.s.DB().SetMaxOpenConns(1) // one connection, whose counters rowsRead flushes
				exec("VACUUM ANALYZE " + table)
				read = r.rowsRead
			}
			r.clk.Advance(time.Hour)
			before, began := read(), time.Now()
			if got := r.prune(100); got != 100 {
				t.Fatalf("prune took %d runs, want 100", got)
			}
			for range 20 {
				if _, err := r.be.Get(r.ctx, workflow.RunRef{Flow: "pr", Key: key}); err != nil && key != "" {
					t.Fatal(err)
				}
			}
			took, rows = time.Since(began), read()-before

			// The latest run, which a Get by the key finds, goes first.
			exec("UPDATE " + table + " SET ended_at = 1 WHERE id = (SELECT id FROM " + table + " ORDER BY created_at DESC, id DESC LIMIT 1)")
			before = read()
			if got := r.prune(100); got != 100 {
				t.Fatalf("the prune of the latest run took %d runs, want 100", got)
			}
			last = read() - before
			if key != "" {
				var left int
				if err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+table+" WHERE key_ref IS NOT NULL").Scan(&left); err != nil || left != 0 {
					t.Fatalf("%d runs are still found by the key whose latest run is pruned, %v", left, err)
				}
			}
			return took, rows, last
		}
		plain, plainRows, plainLast := prune("")
		keyed, keyedRows, keyedLast := prune("sync:tenant-7")
		t.Logf("100 runs pruned and 20 reads: %s and %d rows with no key, %s and %d rows of one key's %d runs; with the latest of the key %d rows, against %d",
			plain.Round(time.Millisecond), plainRows, keyed.Round(time.Millisecond), keyedRows, old+1, keyedLast, plainLast)
		if keyed > 5*plain+time.Second {
			t.Errorf("pruning 100 runs of one old key took %s, against %s", keyed, plain)
		}
		if e.Name != "postgres" {
			return
		}
		if plainRows < 100 {
			t.Fatalf("a prune of 100 runs read %d rows: the counter stands still", plainRows)
		}
		if keyedRows > plainRows+2000 { // a few for each run and each Get, and never the key's runs
			t.Errorf("pruning 100 runs of one old key read %d rows, against %d", keyedRows, plainRows)
		}
		if keyedLast > plainLast+5*old {
			t.Errorf("pruning the latest run of an old key read %d rows, against %d: more than once over its %d runs", keyedLast, plainLast, old)
		}
	})
}

// poolListener holds a connection of db while it listens, as pgnotify does.
type poolListener struct {
	db *sql.DB
	up chan struct{}
}

func (l *poolListener) Pool() *sql.DB { return l.db }

func (l *poolListener) Listen(ctx context.Context, _ string, _ func()) error {
	c, err := l.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	close(l.up)
	<-ctx.Done()
	return nil
}

// TestPruneKeepsTheOtherChildrenOfARunThatStays (Postgres): a run its parent has
// forgotten stays, as another write holds one of its children. Its other child stays
// with it, and its key still finds it. All go once that write is over.
func TestPruneKeepsTheOtherChildrenOfARunThatStays(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	r := newDeadRig(t, e)
	top := r.running(func(nr *backend.NewRun) { nr.Key = "acct-1" })
	kids := r.spawn(top, "m#0", 2, nil)
	for _, id := range kids {
		if _, err := r.be.Cancel(r.ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.be.Settle(r.ctx, top.Lease, journal.Settlement{Run: top.Row.ID, Status: journal.RunDone, Output: []byte(`1`), Codec: journal.JSONCodec}); err != nil {
		t.Fatal(err)
	}
	// Forgotten by a parent of its own, and the first one the prune comes to.
	if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+r.loc+"runs SET let_go = 1, ended_at = 1 WHERE id = $1", string(top.Row.ID)); err != nil {
		t.Fatal(err)
	}
	r.clk.Advance(time.Hour)
	prune := func() int {
		n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), N: 10})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	release := holdRow(t, e.Open(t, r.loc).DB(), r.loc+"runs", kids[0])
	defer release()
	// A pruned child leaves a row that keeps its key, which is no run.
	if n, left := prune(), r.countRuns("pruned = 0"); n != 0 || left != 3 {
		t.Fatalf("beside a write that holds one child %d runs were pruned and %d are left, want 0 and 3", n, left)
	}
	if row, err := r.be.Get(r.ctx, workflow.RunRef{Flow: top.Row.Flow, Key: "acct-1"}); err != nil || row.ID != top.Row.ID {
		t.Fatalf("the key of the run that stayed finds %q, %v", row.ID, err)
	}
	release()
	if n, left := prune(), r.countRuns("pruned = 0"); n != 3 || left != 0 {
		t.Fatalf("after that write %d runs were pruned and %d are left, want 3 and 0", n, left)
	}
}
