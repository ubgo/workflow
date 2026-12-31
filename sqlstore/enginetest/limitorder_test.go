package enginetest_test

import (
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

// waitsFor waits until n statements that name the table wait for a lock.
func (r *rig) waitsFor(table string, n int) {
	r.t.Helper()
	const q = `SELECT COUNT(*) FROM pg_stat_activity
	WHERE wait_event_type = 'Lock' AND position($1 in query) > 0`
	for end := time.Now().Add(20 * time.Second); ; { // the question is a round trip: nothing else lies between two
		var got int
		if err := r.s.DB().QueryRowContext(r.ctx, q, "FROM "+r.loc+table+" ").Scan(&got); err != nil {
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

// askedBy makes the saved state of a run say that another waits for its attempt to end.
func (r *rig) askedBy(id, caller workflow.RunID) {
	r.t.Helper()
	table := r.e.Table(r.loc, "runs")
	var state []byte
	if err := r.s.DB().QueryRowContext(r.ctx, "SELECT state FROM "+table+" WHERE id = "+ph(r.e, 1), string(id)).Scan(&state); err != nil {
		r.t.Fatal(err)
	}
	with := strings.Replace(string(state), "{", `{"askedBy":["`+string(caller)+`"],`, 1)
	if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+table+" SET state = "+ph(r.e, 1)+" WHERE id = "+ph(r.e, 2), []byte(with), string(id)); err != nil {
		r.t.Fatal(err)
	}
}
