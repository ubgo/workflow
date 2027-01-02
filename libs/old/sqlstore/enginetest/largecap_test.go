package enginetest_test

import (
	"testing"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestALargeCapWritesEachWaiterOnce: forty runs of a flow that no worker serves now were
// offered a slot of a key whose cap a person raised to fifty. A run of another flow is let in
// under the key, and ends. Nothing changed for the forty: they are due already, and stay so.
// Neither write may write their rows again. (TestALiftedCapWritesEachWaiterOnce asks the same
// for a key with no cap.)
func TestALargeCapWritesEachWaiterOnce(t *testing.T) {
	const waiters = 40
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		runs := e.Table(r.loc, "runs")
		log := e.Table(r.loc, "runs") + "_wrote"
		exec := func(q string) {
			t.Helper()
			if _, err := r.s.DB().ExecContext(r.ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		// wrote is how many rows of waiters were written since it was asked last.
		wrote := func() int {
			t.Helper()
			n := r.count("SELECT COUNT(*) FROM " + log)
			exec("DELETE FROM " + log)
			return n
		}

		r.holder("other", times(waiters, "front")...)
		if err := r.be.SetLimit(r.ctx, "ws", backend.MaxRuns(50)); err != nil {
			t.Fatal(err)
		}
		const offered = "flow = 'front' AND blocked IS NOT NULL AND claim_at = wake_at"
		if n := r.countRuns(offered); n != waiters {
			t.Fatalf("setting: %d waiters were offered a slot, want %d", n, waiters)
		}

		exec("CREATE TABLE " + log + " (id TEXT)")
		if e.Name == "postgres" {
			fn := runs + "_note_fn"
			t.Cleanup(func() { _, _ = r.s.DB().Exec("DROP FUNCTION IF EXISTS " + fn + "() CASCADE") })
			exec("CREATE FUNCTION " + fn + "() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO " + log + " VALUES (NEW.id); RETURN NULL; END $$")
			exec("CREATE TRIGGER " + runs + "_note AFTER UPDATE ON " + runs + " FOR EACH ROW WHEN (NEW.flow = 'front') EXECUTE FUNCTION " + fn + "()")
		} else {
			exec("CREATE TRIGGER " + runs + "_note AFTER UPDATE ON " + runs + " WHEN NEW.flow = 'front' BEGIN INSERT INTO " + log + " VALUES (NEW.id); END")
		}
		exec("UPDATE " + runs + " SET claim_at = claim_at WHERE flow = 'front'")
		if n := wrote(); n != waiters {
			t.Fatalf("setting: the trigger noted %d writes of %d", n, waiters)
		}

		r.create("other")
		cs := r.claim(1, "other")
		if len(cs) != 1 {
			t.Fatalf("setting: a claim took %d runs, want 1", len(cs))
		}
		if n := wrote(); n != 0 {
			t.Fatalf("setting: the claim of another flow wrote %d waiters", n)
		}
		if !r.admit(cs[0], "ws") {
			t.Fatal("setting: the run was refused beside free slots")
		}
		if n := wrote(); n != 0 {
			t.Errorf("the admission of one run wrote the rows of %d waiters that were due already, want 0", n)
		}
		r.finish(cs[0])
		if n := wrote(); n != 0 {
			t.Errorf("the end of one run wrote the rows of %d waiters that were due already, want 0", n)
		}
		if n := r.countRuns(offered); n != waiters {
			t.Errorf("%d waiters are offered a slot at the end, want %d", n, waiters)
		}
	})
}

// TestALargeCapLetsEveryWaiterIn: 400 runs wait for a key, and its cap goes up to 1,000. One
// write offers 256 of them a slot, each admission brings in the next one, and all are let in
// though no run ends meanwhile.
func TestALargeCapLetsEveryWaiterIn(t *testing.T) {
	const waiters, atATime = 400, 256
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		r.holder("other")
		for range waiters {
			r.create("plan")
		}
		for cs := r.claim(100, "plan"); len(cs) > 0; cs = r.claim(100, "plan") {
			for _, c := range cs {
				if r.admit(c, "ws") {
					t.Fatal("setting: a run was let in beside the holder")
				}
			}
		}
		const offered = "blocked IS NOT NULL AND claim_at = wake_at"
		if n := r.countRuns("blocked IS NOT NULL"); n != waiters || r.countRuns(offered) != 0 {
			t.Fatalf("setting: %d runs wait, %d with an offer, want %d and none", n, r.countRuns(offered), waiters)
		}
		if err := r.be.SetLimit(r.ctx, "ws", backend.MaxRuns(1000)); err != nil {
			t.Fatal(err)
		}
		for left := waiters; left > 0; {
			if n := r.countRuns(offered); n != min(left, atATime) {
				t.Fatalf("%d of the %d runs that wait have an offer, want %d", n, left, min(left, atATime))
			}
			cs := r.claim(50, "plan")
			if len(cs) != 50 {
				t.Fatalf("a claim took %d runs beside %d that wait, want 50", len(cs), left)
			}
			for _, c := range cs {
				if !r.admit(c, "ws") {
					t.Fatalf("a run was refused under a cap of 1,000, %d before it", waiters-left)
				}
				left--
			}
		}
	})
}
