package enginetest_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// holdLimit (Postgres) holds the row of a limit key, as a start with SkipWhenFull in
// an app's transaction does until the app commits.
func holdLimit(t *testing.T, r *rig, key string) (release func()) {
	t.Helper()
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	release = func() { _ = tx.Rollback() }
	t.Cleanup(release)
	var one int
	if err := tx.QueryRowContext(r.ctx, "SELECT 1 FROM "+r.loc+"limits WHERE lkey = $1 FOR UPDATE", key).Scan(&one); err != nil {
		t.Fatal(err)
	}
	return release
}

// limitIsFree fails the test when another transaction holds the row of the key.
func limitIsFree(t *testing.T, r *rig, key, what string) {
	t.Helper()
	var one int
	if err := r.s.DB().QueryRowContext(r.ctx, "SELECT 1 FROM "+r.loc+"limits WHERE lkey = $1 FOR UPDATE NOWAIT", key).Scan(&one); err != nil {
		t.Errorf("%s holds the limit %s: %v", what, key, err)
	}
}

// TestAHeldLimitStopsNoClaim (Postgres): a worker took a run for a freed slot and died
// before it asked for the slot, and the run was asked to cancel. An app's transaction
// holds the limit's row. A claim that cannot pass the slot on now still takes its own
// work, and the run ends and its slot goes on once the app commits.
func TestAHeldLimitStopsNoClaim(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	r.create("other")
	holder := r.claim(1, "other")
	if len(holder) != 1 || !r.admit(holder[0], "ws") {
		t.Fatal("the holder was not admitted")
	}
	for range 2 {
		r.create("waits")
		r.clk.Advance(time.Millisecond) // due in this order
		if cs := r.claim(1, "waits"); len(cs) != 1 || r.admit(cs[0], "ws") {
			t.Fatalf("%d waiters claimed, or one was admitted beside the holder", len(cs))
		}
	}
	r.finish(holder[0])
	taken := r.claim(10, "waits")
	if len(taken) != 1 {
		t.Fatalf("%d waiters taken for one slot", len(taken))
	}
	r.die(taken[0].Row.ID)
	due := r.create("plan")

	release := holdLimit(t, &r.rig, "ws")
	cs, _, err := r.be.Claim(r.ctx, planClaim(1))
	if err != nil {
		t.Errorf("a claim of another flow while an app's transaction holds the limit: %v", err)
	} else if len(cs) != 1 || cs[0].Row.ID != due {
		t.Errorf("the claim took %d runs, want the due one", len(cs))
	}
	release()

	r.clk.Advance(2 * time.Minute)
	r.other(0)
	if got := r.status(taken[0].Row.ID); got != journal.RunCancelled {
		t.Errorf("the dead run is %s, want cancelled", got)
	}
	if next := r.claim(10, "waits"); len(next) != 1 || !r.admit(next[0], "ws") {
		t.Errorf("%d waiters taken once the slot is free, want one, admitted", len(next))
	}
}

// TestAHeldLimitStopsNoClaimOfADeadWorkersRun (Postgres): the same, but nobody asked to
// cancel the run. The claim that would take it on has to pass its offer to the next
// waiter, whose key's row the app holds: it leaves the run and takes the others. When
// the run cannot be read, it is left in the same way.
func TestAHeldLimitStopsNoClaimOfADeadWorkersRun(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	for _, damaged := range []bool{false, true} {
		t.Run(map[bool]string{false: "whole", true: "damaged"}[damaged], func(t *testing.T) {
			r := newDeadRig(t, e)
			r.create("other")
			holder := r.claim(1, "other")
			if len(holder) != 1 || !r.admit(holder[0], "ws") {
				t.Fatal("the holder was not admitted")
			}
			waiter := r.create("waits")
			if cs := r.claim(1, "waits"); len(cs) != 1 || r.admit(cs[0], "ws") {
				t.Fatal("the waiter was not claimed, or was admitted beside the holder")
			}
			r.finish(holder[0])
			if cs := r.claim(1, "waits"); len(cs) != 1 {
				t.Fatal("the waiter was not claimed for the free slot")
			}
			r.clk.Advance(2 * time.Minute) // its worker died
			if damaged {
				r.spoil(waiter)
			}
			due := r.create("plan")

			release := holdLimit(t, &r.rig, "ws")
			ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
			defer cancel()
			cs, _, err := r.be.Claim(ctx, claimBy("n1", time.Minute, 10, "waits", "plan"))
			if err != nil {
				t.Errorf("a claim while an app's transaction holds the limit: %v", err)
			} else if len(cs) != 1 || cs[0].Row.ID != due {
				t.Errorf("the claim took %d runs, want the due one of the other flow", len(cs))
			}
			if n := r.countRuns("id = '" + string(waiter) + "' AND woken IS NOT NULL"); n != 1 {
				t.Error("the claim that left the run took its offer: nobody passes the slot on now")
			}
			release()
			want := 1
			if damaged {
				want = 0
			}
			if cs := r.claim(10, "waits"); len(cs) != want {
				t.Errorf("%d runs taken once the limit is free, want %d", len(cs), want)
			}
		})
	}
}

// byHash makes a row for each of two limit keys, and answers them in the order in which
// every write locks them.
func byHash(t *testing.T, r *rig) (first, second string) {
	t.Helper()
	for _, k := range []string{"desk", "printer"} {
		if err := r.be.SetLimit(r.ctx, k, backend.MaxRuns(5)); err != nil {
			t.Fatal(err)
		}
	}
	q := "SELECT lkey FROM " + r.loc + "limits ORDER BY key_hash "
	if err := r.s.DB().QueryRowContext(r.ctx, q+"LIMIT 1").Scan(&first); err != nil {
		t.Fatal(err)
	}
	if err := r.s.DB().QueryRowContext(r.ctx, q+"DESC LIMIT 1").Scan(&second); err != nil {
		t.Fatal(err)
	}
	return first, second
}

// skip is a SkipWhenFull key with room.
func skip(k string) journal.LimitKey { return journal.LimitKey{Key: k, Max: 5, SkipWhenFull: true} }

// TestAStartLocksItsLimitsInOneOrder (Postgres): a start names two SkipWhenFull keys,
// the one that other writes lock last first. While it waits for one it holds none that
// they take after it, or the two would wait for each other, and Postgres would abort
// the app's transaction.
func TestAStartLocksItsLimitsInOneOrder(t *testing.T) {
	run := func(t *testing.T, start func(r *deadRig, first, second journal.LimitKey) error) {
		r := newDeadRig(t, enginetest.PostgresOnly(t))
		first, second := byHash(t, &r.rig)
		release := holdLimit(t, &r.rig, first)
		done := make(chan error, 1)
		go func() { done <- start(r, skip(first), skip(second)) }()
		r.blocked(1)
		limitIsFree(t, &r.rig, second, "a start that waits for "+first)
		release()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	inApp := func(r *deadRig, runs ...backend.NewRun) error {
		tx, err := r.s.DB().BeginTx(r.ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		for _, nr := range runs {
			if _, err := r.be.StartTx(r.ctx, tx, nr); err != nil {
				return err
			}
		}
		return tx.Commit()
	}
	with := func(keys ...journal.LimitKey) backend.NewRun {
		nr := planRun()
		nr.Limits = keys
		return nr
	}
	t.Run("Create", func(t *testing.T) {
		run(t, func(r *deadRig, first, second journal.LimitKey) error {
			_, err := r.be.Create(r.ctx, with(second, first))
			return err
		})
	})
	t.Run("StartTx", func(t *testing.T) {
		run(t, func(r *deadRig, first, second journal.LimitKey) error { return inApp(r, with(second, first)) })
	})
	t.Run("two runs in one Create", func(t *testing.T) {
		run(t, func(r *deadRig, first, second journal.LimitKey) error {
			_, err := r.be.Create(r.ctx, with(second), with(first))
			return err
		})
	})
}

// TestACancelledRunAsksForNoLimit (Postgres): a child that was asked to cancel comes to
// its admission and ends there. While its end waits for the row of its parent, or of
// another run that waits for that end, it holds no limit: the writes of those lock
// their own run first and the limits after it.
func TestACancelledRunAsksForNoLimit(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	t.Run("before its parent", func(t *testing.T) { cancelledAsksForNoLimit(t, e, false) })
	t.Run("before a run that waits for its end", func(t *testing.T) { cancelledAsksForNoLimit(t, e, true) })
}

func cancelledAsksForNoLimit(t *testing.T, e enginetest.Engine, byCaller bool) {
	r := newDeadRig(t, e)
	top, caller := r.running(nil), r.running(nil)
	held := top.Row.ID
	if byCaller {
		held = caller.Row.ID
	}
	putChildCall(t, r.ctx, r.be, top, "c#0", journal.KindCall)
	nr := childRun(top, "c#0", "kid", 0, 0)
	r.add(nr)
	kid := r.take(nr.ID)[0]
	if err := r.be.SetLimit(r.ctx, "ws", backend.MaxRuns(0)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.be.Cancel(r.ctx, nr.ID); err != nil {
		t.Fatal(err)
	}
	r.askedBy(nr.ID, caller.Row.ID)
	release := holdRow(t, r.s.DB(), r.loc+"runs", held)
	defer release()
	type answer struct {
		ok  bool
		err error
	}
	done := make(chan answer, 1)
	go func() {
		ok, _, err := r.be.Admit(r.ctx, backend.Admission{Run: nr.ID, Lease: kid.Lease, Keys: []journal.LimitKey{{Key: "ws", Max: 1}}})
		done <- answer{ok, err}
	}()
	r.blocked(1)
	limitIsFree(t, &r.rig, "ws", "a cancelled child that waits for the row of a run above it")
	release()
	if a := <-done; a.err != nil || a.ok {
		t.Errorf("the admission of a cancelled run: %v, %v; want it refused", a.ok, a.err)
	}
	if got := r.status(nr.ID); got != journal.RunCancelled {
		t.Errorf("the child is %s, want cancelled", got)
	}
}

// TestAStartWaitsForARunBeforeItsLimits (Postgres): one start of a call names a run that
// is there and busy, and another asks for two limits. While the call waits for that run
// it holds no limit: the run may be about to give a slot of one back.
func TestAStartWaitsForARunBeforeItsLimits(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	first, second := byHash(t, &r.rig)
	there := planRun()
	there.Key = "the-same"
	r.add(there)
	release := holdRow(t, r.s.DB(), r.loc+"runs", there.ID)
	again, fresh := there, planRun()
	again.ID, fresh.Limits = journal.NewRunID(), []journal.LimitKey{skip(first), skip(second)}
	done := make(chan error, 1)
	go func() {
		_, err := r.be.Create(r.ctx, again, fresh)
		done <- err
	}()
	r.blocked(1)
	limitIsFree(t, &r.rig, first, "a call that waits for a run")
	release()
	if err := <-done; err != nil {
		t.Error(err)
	}
}

// TestAKeyTakenBesideAWaitForALimit (Postgres): while a start waits for the second of its
// limits, another start makes a run under its key. The first lets its limits go before it
// waits for that run, and answers with it.
func TestAKeyTakenBesideAWaitForALimit(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	first, second := byHash(t, &r.rig)
	letGo := holdLimit(t, &r.rig, second)
	winner := planRun()
	winner.Key = "the-same"
	late := winner
	late.ID, late.Limits = journal.NewRunID(), []journal.LimitKey{skip(first), skip(second)}
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	type answer struct {
		made []backend.Created
		err  error
	}
	done := make(chan answer, 1)
	go func() {
		made, err := r.be.StartTx(r.ctx, tx, late)
		done <- answer{made, err}
	}()
	r.blocked(1)
	r.add(winner)
	release := holdRow(t, r.s.DB(), r.loc+"runs", winner.ID)
	letGo()
	// The start goes from its wait for the limit to one for the run: only the second
	// statement is on the table of runs.
	r.waitsFor("runs", 1)
	limitIsFree(t, &r.rig, first, "a start that waits for the run of its key")
	release()
	if a := <-done; a.err != nil || len(a.made) != 1 || !a.made[0].Existing || a.made[0].ID != winner.ID {
		t.Errorf("the start answers %+v, %v; want the run %s", a.made, a.err, winner.ID)
	}
}

// TestAStartWhoseKeyIsLetGo (Postgres): a start waits for the run that has its key, and
// that run ends and lets the key go. The start makes a run then, and locks its limits in
// the one order.
func TestAStartWhoseKeyIsLetGo(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	first, second := byHash(t, &r.rig)
	before := r.running(func(nr *backend.NewRun) { nr.Key = "the-same" })
	next := planRun()
	next.Key, next.Limits = "the-same", []journal.LimitKey{skip(second), skip(first)}
	release := holdRow(t, r.s.DB(), r.loc+"runs", before.Row.ID)
	letGo := holdLimit(t, &r.rig, first)
	ended, started := make(chan error, 1), make(chan error, 1)
	go func() {
		s := doneSettle
		s.Run = before.Row.ID
		_, err := r.be.Settle(r.ctx, before.Lease, s)
		ended <- err
	}()
	r.blocked(1)
	go func() {
		made, err := r.be.Create(r.ctx, next)
		if err == nil && made[0].Existing {
			err = errors.New("the start found the run that had ended")
		}
		started <- err
	}()
	r.blocked(2)
	release()
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	r.waitsFor("limits", 1)
	limitIsFree(t, &r.rig, second, "a start that waits for a limit before it")
	letGo()
	if err := <-started; err != nil {
		t.Error(err)
	}
}

// waitsFor waits until n statements that name the table wait for a lock.
func (r *rig) waitsFor(table string, n int) {
	r.t.Helper()
	const q = `SELECT COUNT(*) FROM pg_stat_activity
	WHERE wait_event_type = 'Lock' AND position($1 in query) > 0`
	for end := time.Now().Add(20 * time.Second); ; { // the question is a round trip: nothing else lies between two
		var got int
		if err := r.s.DB().QueryRowContext(r.ctx, q, "FROM "+r.loc+table).Scan(&got); err != nil {
			r.t.Fatal(err)
		}
		if got == n {
			return
		}
		if time.Now().After(end) {
			r.t.Fatalf("%d statements wait for a row of %s, want %d", got, table, n)
		}
	}
}

// TestAnOfferIsLockedInItsTurn (Postgres): a run was claimed for a slot of a key that its
// body does not name any more. Its admission locks that key in the one order too.
func TestAnOfferIsLockedInItsTurn(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	first, second := byHash(t, &r.rig)
	if err := r.be.SetLimit(r.ctx, first, backend.MaxRuns(1)); err != nil {
		t.Fatal(err)
	}
	holder := r.running(nil)
	if !r.admit(holder, first) {
		t.Fatal("the holder was not admitted")
	}
	waiter := r.running(nil)
	if r.admit(waiter, first) {
		t.Fatal("two runs in one slot")
	}
	r.finish(holder)
	waiter = r.take(waiter.Row.ID)[0]
	release := holdLimit(t, &r.rig, first)
	done := make(chan bool, 1)
	go func() {
		ok, _, err := r.be.Admit(r.ctx, backend.Admission{Run: waiter.Row.ID, Lease: waiter.Lease, Keys: []journal.LimitKey{{Key: second, Max: 5}}})
		done <- ok && err == nil
	}()
	r.blocked(1)
	limitIsFree(t, &r.rig, second, "an admission that waits for the key it was offered")
	release()
	if !<-done {
		t.Error("the run was not admitted")
	}
}

// TestAMoveLocksItsRunsInOneWalk (Postgres): a damaged run takes no place in a move, so
// the move reads on, and finds a child of a run it has moved. While it waits for the
// child it does not hold the parent: the end of the child wants that one next.
func TestAMoveLocksItsRunsInOneWalk(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	parent := r.running(func(nr *backend.NewRun) { nr.ID = "r_2" })
	putChildCall(t, r.ctx, r.be, parent, "c#0", journal.KindCall)
	kid := childRun(parent, "c#0", "kid", 0, 0)
	kid.ID = "r_3"
	damaged := planRun()
	damaged.ID = "r_1"
	r.add(damaged, kid)
	r.spoil(damaged.ID)
	release := holdRow(t, r.s.DB(), r.loc+"runs", kid.ID)
	type answer struct {
		n   int
		err error
	}
	done := make(chan answer, 1)
	go func() {
		n, err := r.be.MoveMatching(r.ctx, backend.MoveFilter{Flow: "plan", Pin: 1}, 2, 2)
		done <- answer{n, err}
	}()
	r.blocked(1)
	r.free("a move", parent.Row.ID)
	release()
	a := <-done
	damagedIs(t, "the move", a.err, damaged.ID)
	if a.n != 2 {
		t.Errorf("moved %d runs, want the two good ones", a.n)
	}
}

// TestAMoveLeavesLateRunsToTheNextCall (Postgres): a move has begun again for a run it
// had not locked. A run that came meanwhile does not make it begin once more: beside
// steady starts it would never end. The next call moves that one.
func TestAMoveLeavesLateRunsToTheNextCall(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	run := func(id workflow.RunID) backend.NewRun {
		nr := planRun()
		nr.ID = id
		return nr
	}
	r.add(run("r_1"), run("r_3"))
	r.spoil("r_1")
	release := holdRow(t, r.s.DB(), r.loc+"runs", "r_3")
	move := func() (int, error) {
		return r.be.MoveMatching(r.ctx, backend.MoveFilter{Flow: "plan", Pin: 1}, 2, 2)
	}
	type answer struct {
		n   int
		err error
	}
	done := make(chan answer, 1)
	go func() {
		n, err := move()
		done <- answer{n, err}
	}()
	r.blocked(1)
	r.add(run("r_2"), run("r_4")) // the first try finds r_4 after r_3, and the second one r_2 before it
	release()
	a := <-done
	damagedIs(t, "the first move", a.err, "r_1")
	if left := r.countRuns("pin = 1 AND id = 'r_2'"); a.n != 2 || left != 1 {
		t.Errorf("the first call moved %d runs and left %d late ones, want 2 and 1", a.n, left)
	}
	n, err := move()
	damagedIs(t, "the next move", err, "r_1")
	if left := r.countRuns("pin = 1 AND id <> 'r_1'"); n != 1 || left != 0 {
		t.Errorf("the next call moved %d runs and left %d, want 1 and none", n, left)
	}
}

// TestACancelledChildEndsInOneOrder (Postgres): a child was cancelled, and its state says
// that its parent waits for it to end. The end writes the parent's group and the parent.
// While it waits for the group it does not hold the parent, which others lock after it.
func TestACancelledChildEndsInOneOrder(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	top := r.running(nil)
	kid := r.take(r.spawn(top, "m#0", 2, nil)...)[0]
	if _, err := r.be.Cancel(r.ctx, kid.Row.ID); err != nil {
		t.Fatal(err)
	}
	r.askedBy(kid.Row.ID, top.Row.ID)
	release := r.holdRows("group_parts", top.Row.ID)
	defer release()
	done := make(chan error, 1)
	go func() {
		_, err := r.be.Settle(r.ctx, kid.Lease, journal.Settlement{Run: kid.Row.ID, Status: journal.RunCancelled})
		done <- err
	}()
	r.blocked(1)
	r.free("the end of a cancelled child", top.Row.ID)
	release()
	if err := <-done; err != nil {
		t.Error(err)
	}
}

// TestADeadChildEndsInOneOrder (Postgres): the worker of such a child is dead, and a claim or
// another Cancel ends it. Each waits for the parent's group before it locks the parent. A
// claim gives up after a short wait and tries again later, so that one claims until the
// child has ended.
func TestADeadChildEndsInOneOrder(t *testing.T) {
	for what, end := range map[string]func(r *deadRig, kid workflow.RunID) error{
		"the claim that ends a dead child": func(r *deadRig, kid workflow.RunID) error {
			for {
				if _, _, err := r.be.Claim(r.ctx, planClaim(0)); err != nil {
					return err
				}
				row, err := r.be.Get(r.ctx, workflow.RunRef{ID: kid})
				if err != nil || row.Status == journal.RunCancelled {
					return err
				}
				r.clk.Advance(2 * time.Minute)
			}
		},
		"the cancel of a dead child": func(r *deadRig, kid workflow.RunID) error {
			_, err := r.be.Cancel(r.ctx, kid)
			return err
		},
	} {
		t.Run(what, func(t *testing.T) {
			r := newDeadRig(t, enginetest.PostgresOnly(t))
			top := r.running(nil)
			kid := r.take(r.spawn(top, "m#0", 2, nil)...)[0]
			r.die(kid.Row.ID)
			r.askedBy(kid.Row.ID, top.Row.ID)
			release := r.holdRows("group_parts", top.Row.ID)
			defer release()
			done := make(chan error, 1)
			go func() { done <- end(r, kid.Row.ID) }()
			r.blocked(1)
			r.free(what, top.Row.ID)
			release()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
	}
}

// askedBy makes the saved state of a run say that another waits for its attempt to end.
func (r *rig) askedBy(id, caller workflow.RunID) {
	r.t.Helper()
	table := r.e.Table(r.loc, "runs")
	var state []byte
	if err := r.s.DB().QueryRowContext(r.ctx, "SELECT state FROM "+table+" WHERE id = "+ph(r.e, 1), string(id)).Scan(&state); err != nil {
		r.t.Fatal(err)
	}
	const begin = `{"state":{`
	with := strings.Replace(string(state), begin, begin+`"askedBy":["`+string(caller)+`"],`, 1)
	if with == string(state) {
		r.t.Fatalf("the saved state of run %s does not begin with %s", id, begin)
	}
	if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+table+" SET state = "+ph(r.e, 1)+" WHERE id = "+ph(r.e, 2), []byte(with), string(id)); err != nil {
		r.t.Fatal(err)
	}
}
