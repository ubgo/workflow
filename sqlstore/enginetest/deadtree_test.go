package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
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

// TestADeepDeadFamilyEnds: a dead run whose one child waits for
// 450 of its own. All end, and each end is answered once.
func TestADeepDeadFamilyEnds(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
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
		if n := r.countRuns("status = 'cancelled'"); len(ended) != 452 || n != 452 {
			t.Fatalf("%d ends answered, %d runs cancelled, want 452", len(ended), n)
		}
	})
}

// TestARunBetweenIsNotTaken (Postgres): some of the children of a
// deep dead family are in other hands, so the claim cancels the others and
// stops. What it did stays, and the run between, all but due, is handed to no
// worker, also after a pause and its end, until the dead run ends and it with it.
func TestARunBetweenIsNotTaken(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	r := newDeadRig(t, e)
	top, mid, kids := r.between(450)
	r.die(top.Row.ID)
	last := slices.Max(kids) // a part goes by id
	release := holdRow(t, e.Open(t, r.loc).DB(), r.loc+"runs", last)
	r.other(0)
	if n := r.countRuns("status = 'cancelled'"); n < 200 || r.status(top.Row.ID) != journal.RunRunning {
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
	e := enginetest.PostgresOnly(t)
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
	r.add(kids...)
	r.die(top.Row.ID)
	defer holdRow(t, e.Open(t, r.loc).DB(), r.loc+"runs", slices.Max(ids))()
	r.other(0)
	var dead int64
	if err := r.s.DB().QueryRow("SELECT dead_at FROM "+r.loc+"runs WHERE id = $1", string(top.Row.ID)).Scan(&dead); err != nil {
		t.Fatal(err)
	}
	if n := r.countRuns("status = 'cancelled'"); n < 200 || dead < r.clk.Now().UnixNano() { // now: its time was up, and it gave the run back
		t.Fatalf("%d children are cancelled, and the run is free to take again %v ago", n, r.clk.Now().Sub(time.Unix(0, dead)))
	}
}

// TestADeadEndTouchesNoOtherChild (Postgres): children that ended,
// or are detached, are in other hands. The dead run ends beside them at once,
// a small family and a large one.
func TestADeadEndTouchesNoOtherChild(t *testing.T) {
	e := enginetest.PostgresOnly(t)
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
// the parent started since are not the dead run's to cancel, few or many, also when each
// has a live child of its own and a walk looks at 200 such runs.
func TestADeadEndPassesOverARestartedChild(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for _, c := range []struct {
			n     int
			below bool
		}{{3, false}, {250, false}, {250, true}} {
			n := c.n
			r := newDeadRig(t, e)
			top := r.running(nil)
			kids := r.spawn(top, "m#0", n, nil)
			runs := e.Table(r.loc, "runs")
			for _, id := range kids {
				if !c.below {
					break
				}
				q := "UPDATE " + runs + " SET parent = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
				if _, err := r.s.DB().ExecContext(r.ctx, q, string(id), string(r.create("plan"))); err != nil {
					t.Fatal(err)
				}
			}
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
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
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
				r.clk.Advance(2 * time.Minute) // one that spent its time leaves the run alone for a minute
			}
			if s, live := r.status(top.Row.ID), r.countRuns("flow = 'kids' AND status = 'queued'"); s != journal.RunCancelled || live != n {
				t.Errorf("the dead run is %s and %d of its %d children live (each with a child: %v); want cancelled, and all", s, live, n, c.below)
			}
		}
	})
}

// TestARunStartedAgainIsNotHeldDown (Postgres): between the walk that finds the
// family of a dead run and the write that holds down the runs between, another call
// starts one of them again. The dead run ends, and that one is left to its new
// parent: a claim may take it.
func TestARunStartedAgainIsNotHeldDown(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	met := 0
	for round := 0; met < 3 && round < 9; round++ { // a machine that is slow here lets the hold give up its wait, which proves nothing
		r := newDeadRig(t, e)
		top, mid, _ := r.between(250)
		var state []byte
		runs, db := r.loc+"runs", r.s.DB()
		if err := db.QueryRowContext(r.ctx, "SELECT state FROM "+runs+" WHERE id = $1", string(mid)).Scan(&state); err != nil {
			t.Fatal(err)
		}
		r.die(top.Row.ID)
		tx, err := db.BeginTx(r.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		again := strings.Replace(string(state), "/c#0", "/x#0", 1)
		if _, err := tx.ExecContext(r.ctx, "UPDATE "+runs+" SET state = $1 WHERE id = $2", []byte(again), string(mid)); err != nil {
			t.Fatal(err)
		}
		end := overOrWaits(t, r.ctx, db, r.loc, func() error {
			_, _, err := r.be.Claim(r.ctx, claimBy("n2", time.Minute, 0, "else"))
			return err
		})
		if r.waiting() > 0 {
			met++
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		end()
		for i := 0; i < 20 && r.status(top.Row.ID) != journal.RunCancelled; i++ { // a claim ends what its time allows
			r.other(0)
		}
		if s, left := r.status(top.Row.ID), r.countRuns("id = '"+string(mid)+"' AND status = 'waiting' AND dead_at IS NULL"); s != journal.RunCancelled || left != 1 {
			t.Fatalf("the dead run is %s, the one started again is free: %v; want cancelled, and true", s, left == 1)
		}
	}
	if met == 0 {
		t.Error("no claim waited for the run that was started again: this test shows nothing")
	}
}

// TestADeadEndNeedsNoRoomForWork (Postgres): work fills its part
// of the pool. The end of a large family uses the claims' reserve throughout.
func TestADeadEndNeedsNoRoomForWork(t *testing.T) {
	e := enginetest.PostgresOnly(t)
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
	r.blocked(2) // work fills its part of the pool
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

// TestPruneLeavesAGroupInOtherHands (Postgres): a detached child of a finished
// run ends in the app's transaction, still open. A prune takes the other
// finished run at once, and that one once the child's end is in.
func TestPruneLeavesAGroupInOtherHands(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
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
// stopped by a trigger, has its group when a detached child ends, the group's
// last one or not. The child's end is kept, and nothing of the group is left.
func TestAChildEndsBesideItsParentsPrune(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	for _, last := range []bool{false, true} {
		t.Run("last="+strconv.FormatBool(last), func(t *testing.T) {
			r := newDeadRig(t, e)
			a, b := r.ending()
			if last {
				r.finish(b)
			}
			db := r.s.DB()
			deleting, goOn := stopWrites(t, r.ctx, db, r.loc, "BEFORE DELETE", "")
			pruned := make(chan error, 1)
			go func() {
				_, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now().Add(-time.Minute), N: 10})
				pruned <- err
			}()
			deleting()
			ended := overOrWaits(t, r.ctx, db, r.loc, func() error {
				s := doneSettle
				s.Run = a.Row.ID
				_, err := r.be.Settle(r.ctx, a.Lease, s)
				return err
			})
			goOn()
			ended()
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

// TestLiveAndMoveReadOnePin (Postgres): 40,000 ended runs of a pin
// and as many live ones of another flow, analyzed. Asking for the pin's live
// runs, and moving them, reads neither.
func TestLiveAndMoveReadOnePin(t *testing.T) {
	r := newPruneRig(t, enginetest.PostgresOnly(t))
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

// TestAWideDeadFamilyEnds: a dead cancelled run has 2,000 children, more than one
// claim ends in its time on most machines (the log says how many claims it took).
// Each claim keeps what it did and still hands out the worker's own run, and every
// end is answered once.
func TestAWideDeadFamilyEnds(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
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
		r.add(kids...)
		if _, err := r.be.Cancel(r.ctx, p.Row.ID); err != nil {
			t.Fatal(err)
		}
		r.clk.Advance(2 * time.Minute)
		ended := map[workflow.RunID]int{}
		claims := 0
		for i := 0; r.status(p.Row.ID) == journal.RunRunning; i++ {
			claims++
			due := planRun()
			r.add(due)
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
		t.Logf("the family ended in %d claims", claims)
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
