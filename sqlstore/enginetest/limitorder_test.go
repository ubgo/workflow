package enginetest_test

import (
	"testing"
	"time"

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

// TestAStartLocksItsLimitsInOneOrder (Postgres): a start names two SkipWhenFull keys,
// the one that other writes lock last first. While it waits for one it holds none that
// they take after it, or the two would wait for each other, and Postgres would abort
// the app's transaction.
func TestAStartLocksItsLimitsInOneOrder(t *testing.T) {
	skip := func(k string) journal.LimitKey { return journal.LimitKey{Key: k, Max: 5, SkipWhenFull: true} }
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
// its admission and ends there. While its end waits for the row of its parent it holds
// no limit: the parent's own writes lock the parent first and the limits after it.
func TestACancelledRunAsksForNoLimit(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	top := r.running(nil)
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
	release := holdRow(t, r.s.DB(), r.loc+"runs", top.Row.ID)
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
	limitIsFree(t, &r.rig, "ws", "a cancelled child that waits for its parent's row")
	release()
	if a := <-done; a.err != nil || a.ok {
		t.Errorf("the admission of a cancelled run: %v, %v; want it refused", a.ok, a.err)
	}
	if got := r.status(nr.ID); got != journal.RunCancelled {
		t.Errorf("the child is %s, want cancelled", got)
	}
}
