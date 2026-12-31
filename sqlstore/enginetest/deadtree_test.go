package enginetest_test

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// spawn makes n queued children of a run by one Spawn, the flow "kids".
func (r *deadRig) spawn(c backend.Claimed, call string, n int, edit func(*backend.NewRun)) []workflow.RunID {
	r.t.Helper()
	putChildCall(r.t, r.ctx, r.be, c, call, journal.KindSpawn)
	var kids []backend.NewRun
	var ids []workflow.RunID
	for i := range n {
		k := childRun(c, call, string(c.Row.ID)+call+strconv.Itoa(i), n, i)
		k.Flow = "kids"
		if edit != nil {
			edit(&k)
		}
		kids, ids = append(kids, k), append(ids, k.ID)
	}
	if _, err := r.be.Create(r.ctx, kids...); err != nil {
		r.t.Fatal(err)
	}
	return ids
}

// take claims these children, in their order.
func (r *deadRig) take(ids ...workflow.RunID) (out []backend.Claimed) {
	r.t.Helper()
	req := planClaim(10)
	req.Flows["mid"], req.Flows["kids"] = req.Flows["plan"], req.Flows["plan"]
	cs, _, err := r.be.Claim(r.ctx, req)
	if err != nil {
		r.t.Fatal(err)
	}
	for _, id := range ids {
		i := slices.IndexFunc(cs, func(c backend.Claimed) bool { return c.Row.ID == id })
		if i < 0 {
			r.t.Fatalf("run %s was not claimed", id)
		}
		out = append(out, cs[i])
	}
	return out
}

// between makes a running run whose one child waits for n children of its own.
func (r *deadRig) between(n int) (top backend.Claimed, mid workflow.RunID, kids []workflow.RunID) {
	r.t.Helper()
	top = r.running(nil)
	putChildCall(r.t, r.ctx, r.be, top, "c#0", journal.KindCall)
	nr := childRun(top, "c#0", "mid", 0, 0)
	nr.Flow = "mid"
	if _, err := r.be.Create(r.ctx, nr); err != nil {
		r.t.Fatal(err)
	}
	c := r.take(nr.ID)[0]
	kids = r.spawn(c, "m#0", n, nil)
	if _, err := r.be.Settle(r.ctx, c.Lease, journal.Settlement{Run: nr.ID, Status: journal.RunWaiting}); err != nil {
		r.t.Fatal(err)
	}
	return top, nr.ID, kids
}

func (r *deadRig) die(id workflow.RunID) {
	r.t.Helper()
	if _, err := r.be.Cancel(r.ctx, id); err != nil {
		r.t.Fatal(err)
	}
	r.clk.Advance(2 * time.Minute)
}

// count reads how many runs are so.
func (r *deadRig) count(e enginetest.Engine, where string) (n int) {
	r.t.Helper()
	if err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+runsTable(e, r.loc)+" WHERE "+where).Scan(&n); err != nil {
		r.t.Fatal(err)
	}
	return n
}

// TestADeepDeadFamilyEnds (design 6.5): a dead run whose one child waits for
// 450 of its own. All end, and each end is answered once.
func TestADeepDeadFamilyEnds(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		top, _, _ := r.between(450)
		r.die(top.Row.ID)
		ended := map[workflow.RunID]int{}
		for range 20 {
			for _, c := range r.other(0) {
				if c.Status == journal.RunCancelled {
					ended[c.Run]++
				}
			}
		}
		for id, n := range ended {
			if n != 1 {
				t.Errorf("the end of %s was answered %d times", id, n)
			}
		}
		if n := r.count(e, "status = 'cancelled'"); len(ended) != 452 || n != 452 {
			t.Fatalf("%d ends answered, %d runs cancelled, want 452", len(ended), n)
		}
	})
}

// TestARunBetweenIsNotTaken (Postgres; design 6.5): some of the children of a
// deep dead family are in other hands, so the claim cancels the others and
// stops. What it did stays, and the run between, all but due, is handed to no
// worker, resumed or not, until the dead run ends and it with it.
func TestARunBetweenIsNotTaken(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	top, mid, kids := r.between(450)
	r.die(top.Row.ID)
	last := slices.Max(kids) // a part goes by id
	release := holdRow(t, e.Open(t, r.loc).DB(), r.loc+"runs", last)
	r.other(0)
	if n := r.count(e, "status = 'cancelled'"); n < 200 || r.status(top.Row.ID) != journal.RunRunning {
		t.Fatalf("%d runs are cancelled, the dead one is %s; want most of the children, and it running", n, r.status(top.Row.ID))
	}
	release()
	// The last ones end by themselves: now the run between is due.
	for _, id := range kids {
		if _, err := r.be.Cancel(r.ctx, id); err != nil && r.status(id) != journal.RunCancelled {
			t.Fatal(err)
		}
	}
	if s := r.status(mid); s != journal.RunQueued {
		t.Fatalf("the run between is %s, want queued", s)
	}
	for _, target := range []backend.PauseTarget{{}, {Flow: "mid"}} { // a pause and its end write its claim time again
		if target.Flow != "" {
			for _, on := range []bool{true, false} {
				if err := r.be.SetPaused(r.ctx, target, on); err != nil {
					t.Fatal(err)
				}
			}
		}
		req := planClaim(5)
		req.Flows["mid"] = req.Flows["plan"]
		cs, _, err := r.be.Claim(r.ctx, req)
		if err != nil || len(cs) != 0 {
			t.Fatalf("a worker got %d runs, %v; the run between may not go on", len(cs), err)
		}
	}
	r.clk.Advance(2 * time.Minute)
	r.other(0)
	if a, b := r.status(top.Row.ID), r.status(mid); a != journal.RunCancelled || b != journal.RunCancelled {
		t.Fatalf("the dead run is %s, the one between %s; want both cancelled", a, b)
	}
}

// TestADeadRunStaysTaken: the children of Calls write their parent when they
// end. The claim that works on the dead run has it to itself all the same.
func TestADeadRunStaysTaken(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	top := r.running(nil)
	var kids []backend.NewRun
	var ids []workflow.RunID
	for i := range 450 {
		call := "c#" + strconv.Itoa(i)
		putChildCall(t, r.ctx, r.be, top, call, journal.KindCall)
		k := childRun(top, call, "k"+strconv.Itoa(i), 0, 0)
		k.Flow = "kids"
		kids, ids = append(kids, k), append(ids, k.ID)
	}
	if _, err := r.be.Create(r.ctx, kids...); err != nil {
		t.Fatal(err)
	}
	r.die(top.Row.ID)
	defer holdRow(t, e.Open(t, r.loc).DB(), r.loc+"runs", slices.Max(ids))()
	r.other(0)
	var dead int64
	if err := r.s.DB().QueryRow("SELECT dead_at FROM "+r.loc+"runs WHERE id = $1", string(top.Row.ID)).Scan(&dead); err != nil {
		t.Fatal(err)
	}
	if n := r.count(e, "status = 'cancelled'"); n < 200 || dead < r.clk.Now().UnixNano() { // now: its time was up, and it gave the run back
		t.Fatalf("%d children are cancelled, and the run is free to take again %v ago", n, r.clk.Now().Sub(time.Unix(0, dead)))
	}
}

// TestADeadEndTouchesNoOtherChild (Postgres; design 6.9): children that ended,
// or are detached, are in other hands. The dead run ends beside them at once,
// a small family and a large one.
func TestADeadEndTouchesNoOtherChild(t *testing.T) {
	e := pgOnly(t)
	for _, n := range []int{3, 250} {
		r := newDeadRig(t, e)
		top := r.running(nil)
		r.spawn(top, "m#0", n, nil)
		ended := r.spawn(top, "e#0", 2, nil)[0]
		apart := r.spawn(top, "d#0", 2, func(k *backend.NewRun) { k.Parent.Detached = true })
		if _, err := r.be.Cancel(r.ctx, ended); err != nil {
			t.Fatal(err)
		}
		r.die(top.Row.ID)
		db := e.Open(t, r.loc).DB()
		for _, id := range []workflow.RunID{ended, apart[0]} {
			defer holdRow(t, db, r.loc+"runs", id)()
		}
		for range 4 {
			r.other(0)
		}
		if a, b := r.status(top.Row.ID), r.status(apart[1]); a != journal.RunCancelled || b != journal.RunQueued {
			t.Errorf("%d children: the dead run is %s, its detached child %s; want cancelled and queued", n, a, b)
		}
	}
}

// TestADeadEndPassesOverARestartedChild: live children that another call of
// the parent started since are not the dead run's to cancel, few or many.
func TestADeadEndPassesOverARestartedChild(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		for _, n := range []int{3, 250} {
			r := newDeadRig(t, e)
			top := r.running(nil)
			r.spawn(top, "m#0", n, nil)
			runs := runsTable(e, r.loc)
			rows, err := r.s.DB().QueryContext(r.ctx, "SELECT id, state FROM "+runs+" WHERE flow = 'kids'")
			if err != nil {
				t.Fatal(err)
			}
			states := map[string]string{}
			for rows.Next() {
				var id string
				var state []byte
				if err := rows.Scan(&id, &state); err != nil {
					t.Fatal(err)
				}
				states[id] = strings.Replace(string(state), "/m#0", "/x#0", 1)
			}
			if err := rows.Close(); err != nil {
				t.Fatal(err)
			}
			for id, state := range states {
				if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+runs+" SET state = "+ph(e, 1)+" WHERE id = "+ph(e, 2), []byte(state), id); err != nil {
					t.Fatal(err)
				}
			}
			r.die(top.Row.ID)
			for i := 0; i < 20 && r.status(top.Row.ID) != journal.RunCancelled; i++ { // a claim ends what its time allows
				r.other(0)
			}
			if s, live := r.status(top.Row.ID), r.count(e, "flow = 'kids' AND status = 'queued'"); s != journal.RunCancelled || live != n {
				t.Errorf("the dead run is %s and %d of its %d children live; want cancelled, and all", s, live, n)
			}
		}
	})
}

// TestADeadEndNeedsNoRoomForWork (Postgres; design 6.5): work fills its part
// of the pool. The end of a large family uses the claims' reserve throughout.
func TestADeadEndNeedsNoRoomForWork(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	top := r.running(nil)
	r.spawn(top, "m#0", 250, nil)
	busy := r.running(nil)
	r.die(top.Row.ID)
	r.s.DB().SetMaxOpenConns(4)
	apart := e.Open(t, r.loc) // a pool of its own
	release := holdRow(t, apart.DB(), r.loc+"runs", busy.Row.ID)
	work, stop := context.WithCancel(r.ctx)
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() { _, _ = r.be.Resume(work, busy.Row.ID) })
	}
	until(t, r.ctx, "work to fill its part of the pool", func() bool { return r.s.DB().Stats().InUse >= 2 })
	ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
	defer cancel()
	cancelled := func() bool {
		row, err := apart.Backend().Get(ctx, workflow.RunRef{ID: top.Row.ID})
		return err != nil || row.Status == journal.RunCancelled
	}
	for i := 0; i < 20 && !cancelled(); i++ { // a claim ends what its time allows
		if _, _, err := r.be.Claim(ctx, backend.ClaimRequest{Node: "n2", Lease: time.Minute, LiveWithin: time.Minute}); err != nil {
			t.Error(err)
			break
		}
	}
	stop()
	release()
	wg.Wait()
	if s := r.status(top.Row.ID); s != journal.RunCancelled {
		t.Fatalf("the dead run is %s, want cancelled", s)
	}
}

// ending is a finished run with two detached children, both running.
func (r *deadRig) ending() (a, b backend.Claimed) {
	r.t.Helper()
	top := r.running(nil)
	ids := r.spawn(top, "m#0", 2, func(k *backend.NewRun) { k.Parent.Detached = true })
	got := r.take(ids...)
	r.finish(top)
	r.clk.Advance(time.Hour)
	return got[0], got[1]
}

func (r *deadRig) finish(c backend.Claimed) {
	r.t.Helper()
	s := doneSettle
	s.Run = c.Row.ID
	if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
		r.t.Fatal(err)
	}
}

// TestPruneLeavesAGroupInOtherHands (Postgres): a detached child of a finished
// run ends in the app's transaction, still open. A prune takes the other
// finished run at once, and that one once the child's end is in.
func TestPruneLeavesAGroupInOtherHands(t *testing.T) {
	r := newDeadRig(t, pgOnly(t))
	a, _ := r.ending()
	r.finish(r.running(nil))
	r.clk.Advance(time.Hour)
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	s := doneSettle
	s.Run = a.Row.ID
	if _, err := r.be.SettleTx(r.ctx, tx, a.Lease, s); err != nil {
		t.Fatal(err)
	}
	prune := func() int {
		t.Helper()
		ctx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		defer cancel()
		n, err := r.be.Prune(ctx, backend.PruneRequest{Before: r.clk.Now().Add(-time.Minute), N: 10})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := prune(); n != 1 {
		t.Fatalf("beside the child's open end %d runs are pruned, want the other one", n)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if n := prune(); n != 1 {
		t.Fatalf("after it %d runs are pruned, want the child's parent", n)
	}
}

// TestAChildEndsBesideItsParentsPrune (Postgres): the prune of a finished run,
// slowed by a trigger, has its group when a detached child ends, the group's
// last one or not. The child's end is kept, and nothing of the group is left.
func TestAChildEndsBesideItsParentsPrune(t *testing.T) {
	e := pgOnly(t)
	for _, last := range []bool{false, true} {
		t.Run("last="+strconv.FormatBool(last), func(t *testing.T) {
			r := newDeadRig(t, e)
			a, b := r.ending()
			if last {
				r.finish(b)
			}
			db := r.s.DB()
			for _, q := range []string{
				"CREATE FUNCTION " + r.loc + "slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(1); RETURN OLD; END $$",
				"CREATE TRIGGER slow BEFORE DELETE ON " + r.loc + "runs FOR EACH ROW EXECUTE FUNCTION " + r.loc + "slow()",
			} {
				if _, err := db.ExecContext(r.ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP FUNCTION IF EXISTS "+r.loc+"slow() CASCADE") })
			pruned := make(chan error, 1)
			go func() {
				_, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now().Add(-time.Minute), N: 10})
				pruned <- err
			}()
			until(t, r.ctx, "the prune to delete the run", func() bool {
				var n int
				err := db.QueryRowContext(r.ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND query LIKE '%"+r.loc+"runs%'").Scan(&n)
				return err == nil && n > 0
			})
			r.finish(a)
			if err := <-pruned; err != nil {
				t.Fatal(err)
			}
			var ends int
			if err := db.QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+r.loc+"group_ends").Scan(&ends); err != nil && err != sql.ErrNoRows {
				t.Fatal(err)
			}
			if s := r.status(a.Row.ID); s != journal.RunDone || ends != 0 {
				t.Fatalf("the child is %s, %d ends of the group are left; want done and none", s, ends)
			}
		})
	}
}

// TestLiveAndMoveReadOnePin (Postgres; design 6.9): 40,000 ended runs of a pin
// and as many live ones of another flow, analyzed. Asking for the pin's live
// runs, and moving them, reads neither.
func TestLiveAndMoveReadOnePin(t *testing.T) {
	r := newPruneRig(t, pgOnly(t))
	done := r.done("", false)
	runs, db := r.loc+"runs", r.s.DB()
	db.SetMaxOpenConns(1)
	exec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(r.ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO " + runs + " SELECT (jsonb_populate_record(r, CASE WHEN g % 2 = 0 THEN jsonb_build_object('id', 'k' || g) ELSE jsonb_build_object('id', 'k' || g, 'flow', 'other', 'status', 'waiting') END)).* FROM " +
		runs + " r, generate_series(1, 80000) g WHERE r.id = '" + string(done) + "'")
	exec("ANALYZE " + runs)
	read := func() (n int64) {
		t.Helper()
		exec("SELECT pg_stat_force_next_flush()")
		exec("SELECT pg_stat_clear_snapshot()")
		if err := db.QueryRowContext(r.ctx, "SELECT (SELECT SUM(idx_tup_read) FROM pg_stat_user_indexes WHERE relname = $1) + (SELECT seq_tup_read FROM pg_stat_user_tables WHERE relname = $1)", runs).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := read()
	if ids, err := r.be.Live(r.ctx, "pr", 1, 10); err != nil || len(ids) != 0 {
		t.Fatalf("live: %v, %v", ids, err)
	}
	if n, err := r.be.MoveMatching(r.ctx, backend.MoveFilter{Flow: "pr", Pin: 1}, 2, 10); err != nil || n != 0 {
		t.Fatalf("moved %d, %v", n, err)
	}
	if n := read() - before; n > 50 {
		t.Fatalf("they read %d rows of 80,000", n)
	}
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
		var kids []backend.NewRun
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
