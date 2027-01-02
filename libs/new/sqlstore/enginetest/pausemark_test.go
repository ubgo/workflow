package enginetest_test

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// planFlow is the pause of the flow of planRun.
var planFlow = backend.PauseTarget{Flow: "plan"}

// pauseCutOff begins a change of the pause of planFlow, which has to wait for the row that
// held holds, and ends its ctx then.
func pauseCutOff(r *rig, held heldRun, paused bool) {
	r.t.Helper()
	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.be.SetPaused(ctx, planFlow, paused) }()
	held.waiter("the change of the pause to wait for the held row", held.pid)
	cancel()
	if err := <-done; err == nil {
		r.t.Fatal("setting: the change of the pause was not cut off")
	}
	_ = held.tx.Rollback()
}

// TestAPauseKeepsNoRunFromRenewingItsLease (Postgres): a worker has two runs, and another
// write holds the row of the second. A pause of the flow waits for that row. Meanwhile
// the first run renews its lease: a pause that takes long ends no pass.
func TestAPauseKeepsNoRunFromRenewingItsLease(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	r.add(planRun(), planRun())
	cs := r.claim(2, "plan")
	if len(cs) != 2 {
		t.Fatalf("setting: %d runs are claimed, want 2", len(cs))
	}
	slices.SortFunc(cs, func(a, b backend.Claimed) int { return cmp.Compare(a.Row.ID, b.Row.ID) })
	first, second := cs[0], cs[1]
	for _, paused := range []bool{true, false} {
		held := holdRun(t, &r.rig, second.Row.ID)
		done := make(chan error, 1)
		go func() { done <- r.be.SetPaused(r.ctx, planFlow, paused) }()
		held.waiter("the change of the pause to wait for the second run", held.pid)
		ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
		if _, err := r.be.Renew(ctx, first.Row.ID, first.Lease, time.Minute); err != nil {
			t.Errorf("a renewal while pause %v of its flow waits for another run: %v", paused, err)
		}
		cancel()
		_ = held.tx.Rollback()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

// TestAPauseThatWasCutOffHolds (Postgres): the process that pauses a flow ends when it
// has marked one of two runs. No claim takes the other one, a run started since waits
// too, and the pause sent again marks the rest.
func TestAPauseThatWasCutOffHolds(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	a, b := planRun(), planRun()
	r.add(a, b)
	pauseCutOff(&r.rig, holdRun(t, &r.rig, b.ID), true)
	if n := r.countRuns("paused = 1"); n != 1 {
		t.Fatalf("setting: %d runs are marked, want 1", n)
	}
	r.add(planRun())
	if cs := r.claim(10, "plan"); len(cs) != 0 {
		t.Fatalf("a claim took %d runs of a flow whose pause was cut off", len(cs))
	}
	if err := r.be.SetPaused(r.ctx, planFlow, true); err != nil {
		t.Fatal(err)
	}
	if n := r.countRuns("paused = 1"); n != 3 {
		t.Fatalf("%d runs are marked after the pause was sent again, want 3", n)
	}
}

// TestAnUnpauseThatWasCutOffIsStillListed (Postgres): the process that ends a pause dies
// when it has let one of two runs go. The other one is still held, so Paused still names
// the flow, and the unpause sent again lets it go.
func TestAnUnpauseThatWasCutOffIsStillListed(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	a, b := planRun(), planRun()
	r.add(a, b)
	if err := r.be.SetPaused(r.ctx, planFlow, true); err != nil {
		t.Fatal(err)
	}
	pauseCutOff(&r.rig, holdRun(t, &r.rig, b.ID), false)
	if cs := r.claim(10, "plan"); len(cs) != 1 || cs[0].Row.ID != a.ID {
		t.Fatalf("a claim took %d runs, want the one that was let go", len(cs))
	}
	if ps, err := r.be.Paused(r.ctx); err != nil || !slices.Equal(ps, []backend.PauseTarget{planFlow}) {
		t.Fatalf("paused: %v, %v; want the flow, one of its runs is still held", ps, err)
	}
	if err := r.be.SetPaused(r.ctx, planFlow, false); err != nil {
		t.Fatal(err)
	}
	if ps, err := r.be.Paused(r.ctx); err != nil || len(ps) != 0 {
		t.Fatalf("paused: %v, %v; want none", ps, err)
	}
	if cs := r.claim(10, "plan"); len(cs) != 1 || cs[0].Row.ID != b.ID {
		t.Fatalf("a claim took %d runs, want the one the first unpause left", len(cs))
	}
}

// TestAClaimReadsThePauses: a claim takes no run of a paused flow or queue whose runs are
// not marked yet, and takes the others. Lacked does not name them either.
func TestAClaimReadsThePauses(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		slow := planRun()
		slow.Flow, slow.Queue = "mail", "slow"
		free := planRun()
		free.Flow = "mail"
		r.add(planRun(), slow, free)
		for _, row := range []string{"('', 'plan', 1)", "('slow', '', 1)"} { // as the first write of a pause leaves it
			if _, err := r.s.DB().ExecContext(r.ctx, "INSERT INTO "+e.Table(r.loc, "pauses")+" (queue, flow, at) VALUES "+row); err != nil {
				t.Fatal(err)
			}
		}
		if cs := r.claim(10, "plan", "mail"); len(cs) != 1 || cs[0].Row.ID != free.ID {
			t.Fatalf("a claim took %d runs, want the one that no pause covers", len(cs))
		}
		held := queuedRun("plan", "hmac-sha256/gone")
		r.add(held)
		r.mark(held.ID, 0)
		got, err := r.be.Lacked(r.ctx, backend.LackedQuery{Holds: func(string) bool { return false }, Before: r.clk.Now().Add(time.Hour)})
		if err != nil || len(got.Runs) != 0 {
			t.Errorf("lacked: %+v, %v; want none, the flow is paused", got, err)
		}
	})
}

// mark writes the paused column of a run and makes it due.
func (r *rig) mark(id workflow.RunID, paused int) {
	r.t.Helper()
	q := "UPDATE " + r.e.Table(r.loc, "runs") + " SET paused = " + ph(r.e, 1) + ", claim_at = wake_at WHERE id = " + ph(r.e, 2)
	if _, err := r.s.DB().ExecContext(r.ctx, q, paused, string(id)); err != nil {
		r.t.Fatal(err)
	}
}

// TestPausesThatCoverTheSameRuns: four callers pause and unpause a flow and the queue of
// its runs, all at once, while runs are started. In the end each live run is marked as
// the pauses that are left say.
func TestPausesThatCoverTheSameRuns(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, limited(t, 2*time.Minute), e, nil)
		var runs []backend.NewRun
		for range 700 { // more than one part of a pause
			runs = append(runs, planRun())
		}
		r.add(runs...)
		var all sync.WaitGroup
		for i := range 4 {
			target := planFlow
			if i%2 == 1 {
				target = backend.PauseTarget{} // the default queue
			}
			all.Go(func() {
				for round := range 5 {
					if err := r.be.SetPaused(r.ctx, target, (i/2+round)%2 == 0); err != nil {
						t.Errorf("caller %d: %v", i, err)
					}
				}
			})
		}
		all.Go(func() {
			for range 50 {
				if _, err := r.be.Create(r.ctx, planRun()); err != nil {
					t.Errorf("a start: %v", err)
				}
			}
		})
		all.Wait()
		ps, err := r.be.Paused(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		want := "paused <> 0 OR claim_at IS NULL"
		if len(ps) > 0 {
			want = "paused <> 1 OR claim_at IS NOT NULL"
		}
		if n := r.countRuns("status = '" + string(journal.RunQueued) + "' AND (" + want + ")"); n != 0 {
			t.Errorf("%d of 750 runs are not marked as the pauses %v say", n, ps)
		}
	})
}
