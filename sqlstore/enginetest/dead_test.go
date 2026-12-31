package enginetest_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// deadRig is a store on a fake clock with a running run of a flow.
type deadRig struct {
	t   *testing.T
	ctx context.Context
	clk *clock.Fake
	be  *sqlstore.Backend
	s   *sqlstore.Store
	loc string
}

func newDeadRig(t *testing.T, e enginetest.Engine) *deadRig {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
	loc := e.Loc(t)
	s := e.Open(t, loc, sqlstore.WithClock(clk))
	return &deadRig{t: t, ctx: ctx, clk: clk, be: s.Backend(), s: s, loc: loc}
}

func (r *deadRig) running(edit func(*backend.NewRun)) backend.Claimed {
	r.t.Helper()
	nr := planRun()
	if edit != nil {
		edit(&nr)
	}
	if _, err := r.be.Create(r.ctx, nr); err != nil {
		r.t.Fatal(err)
	}
	req := planClaim(1)
	req.Holds = append(req.Holds, "hash:k1")
	cs, _, err := r.be.Claim(r.ctx, req)
	if err != nil || len(cs) != 1 {
		r.t.Fatalf("claim: %d runs, %v", len(cs), err)
	}
	return cs[0]
}

// other is a claim of a worker that serves another flow alone.
func (r *deadRig) other(max int) []journal.Change {
	r.t.Helper()
	cs, changes, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n2", Max: max, Lease: time.Minute, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{"else": {Versions: []backend.ServedVersion{{Version: 7}}}}})
	if err != nil || len(cs) != 0 {
		r.t.Fatalf("the other worker's claim: %d runs, %v", len(cs), err)
	}
	return changes
}

func (r *deadRig) status(id workflow.RunID) workflow.RunStatus {
	r.t.Helper()
	row, err := r.be.Get(r.ctx, workflow.RunRef{ID: id})
	if err != nil {
		r.t.Fatal(err)
	}
	return row.Status
}

// TestAnyClaimEndsACancelledDeadRun (design 6.5, 6.8): a run that was asked to
// cancel and whose lease is over is ended by the next claim, though that
// worker serves neither its flow nor its version, holds none of its keys, has
// no free slot, and its flow and queue are paused. Before the lease is over, or
// with no cancel asked, no claim touches it; a renewal after the request moves
// the time.
func TestAnyClaimEndsACancelledDeadRun(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		for name, tc := range map[string]struct {
			edit  func(*backend.NewRun)
			pause []backend.PauseTarget
			max   int
		}{
			"another flow":     {max: 5},
			"no free slot":     {max: 0},
			"a paused flow":    {max: 5, pause: []backend.PauseTarget{{Flow: "plan"}}},
			"a paused queue":   {max: 5, pause: []backend.PauseTarget{{Queue: "q1"}}, edit: func(nr *backend.NewRun) { nr.Queue = "q1" }},
			"a key it has not": {max: 5, edit: func(nr *backend.NewRun) { nr.KeyHash = "hmac-sha256/k1" }},
		} {
			t.Run(name, func(t *testing.T) {
				r := newDeadRig(t, e)
				c := r.running(tc.edit)
				alone := r.running(nil) // its lease ends too, and nobody asked it to cancel
				for _, p := range tc.pause {
					if err := r.be.SetPaused(r.ctx, p, true); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := r.be.Cancel(r.ctx, c.Row.ID); err != nil {
					t.Fatal(err)
				}
				r.clk.Advance(40 * time.Second)
				if stop, err := r.be.Renew(r.ctx, c.Row.ID, c.Lease, time.Minute); err != nil || !stop {
					t.Fatalf("renew: %v, %v; want the cancel request", stop, err)
				}
				r.clk.Advance(40 * time.Second) // past the first lease, not the renewed one
				if cs := r.other(tc.max); len(cs) != 0 || r.status(c.Row.ID) != journal.RunRunning {
					t.Fatalf("a claim ended a run whose lease is live: %+v", cs)
				}
				r.clk.Advance(21 * time.Second)
				cs := r.other(tc.max)
				if ch, ok := journal.Of(cs, c.Row.ID); len(cs) != 1 || !ok || ch.Was != journal.RunRunning || ch.Status != journal.RunCancelled {
					t.Fatalf("the claim answers %+v, want the dead run cancelled", cs)
				}
				if a, b := r.status(c.Row.ID), r.status(alone.Row.ID); a != journal.RunCancelled || b != journal.RunRunning {
					t.Fatalf("the cancelled run is %s and the other %s, want cancelled and running", a, b)
				}
				if cs := r.other(tc.max); len(cs) != 0 {
					t.Fatalf("the next claim answers it again: %+v", cs)
				}
				if err := r.be.Put(r.ctx, c.Row.ID, c.Lease, journal.Record{Key: "a#0", ID: "a", Kind: journal.KindRun, Status: journal.StatusDone, Attempt: 1}); err == nil {
					t.Fatal("the dead worker still writes")
				}
			})
		}
	})
}

// TestADeadRunThatCannotBeReadStopsNoClaim: a cancelled run of a dead worker
// whose row does not decode is put off; the claim still takes its own work.
func TestADeadRunThatCannotBeReadStopsNoClaim(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		bad, good := r.running(nil), r.running(nil)
		for _, c := range []backend.Claimed{bad, good} {
			if _, err := r.be.Cancel(r.ctx, c.Row.ID); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+runsTable(e, r.loc)+" SET state = "+ph(e, 1)+" WHERE id = "+ph(e, 2), []byte("not json"), string(bad.Row.ID)); err != nil {
			t.Fatal(err)
		}
		r.clk.Advance(2 * time.Minute)
		nr := planRun()
		if _, err := r.be.Create(r.ctx, nr); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if cs, _, err := r.be.Claim(r.ctx, planClaim(1)); err != nil {
				t.Fatal(err)
			} else if len(cs) == 1 && cs[0].Row.ID != nr.ID {
				t.Fatalf("claimed %s, want %s", cs[0].Row.ID, nr.ID)
			}
		}
		if got := r.status(good.Row.ID); got != journal.RunCancelled {
			t.Fatalf("the healthy dead run is %s, want cancelled", got)
		}
		if got := r.status(nr.ID); got != journal.RunRunning {
			t.Fatalf("the new run is %s, want claimed", got)
		}
	})
}

// TestClaimEndsAFamilyOfTheDead: the end of the dead run cancels its children
// and wakes its parent, and the claim answers each change, once however many
// workers claim at that moment.
func TestClaimEndsAFamilyOfTheDead(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		loc := e.Loc(t)
		clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, loc, sqlstore.WithClock(clk)).Backend()
		parent, kid := startFamily(t, ctx, be)
		if _, err := be.Cancel(ctx, kid.Row.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := be.Renew(ctx, kid.Row.ID, kid.Lease, time.Millisecond); err != nil {
			t.Fatal(err)
		}
		clk.Advance(20 * time.Millisecond)
		answers := make(chan []journal.Change, 4)
		for range cap(answers) {
			w := e.Open(t, loc, sqlstore.WithClock(clk)).Backend()
			go func() {
				_, cs, err := w.Claim(ctx, backend.ClaimRequest{Node: "x", Max: 1, Lease: time.Minute, LiveWithin: time.Minute,
					Flows: map[string]backend.ServedFlow{"else": {Versions: []backend.ServedVersion{{Version: 1}}}}})
				if err != nil {
					t.Error(err)
				}
				answers <- cs
			}()
		}
		var all []journal.Change
		for range cap(answers) {
			all = append(all, <-answers...)
		}
		k, okK := journal.Of(all, kid.Row.ID)
		p, okP := journal.Of(all, parent)
		if len(all) != 2 || !okK || !okP || k.Status != journal.RunCancelled || p.Status != journal.RunQueued {
			t.Fatalf("four claims answer %+v; want the child cancelled and its parent queued, once", all)
		}
	})
}

// TestLookingForTheDeadReadsNoTable (Postgres; design 6.9): beside 20,000 live
// and ended runs, analyzed, a claim that serves none of them reads no more of
// the runs than a few index entries, with one dead run to end and with none.
func TestLookingForTheDeadReadsNoTable(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	e := enginetest.Postgres(dsn)
	r := newDeadRig(t, e)
	c := r.running(nil)
	table := runsTable(e, r.loc)
	db := r.s.DB()
	db.SetMaxOpenConns(1) // one connection, whose counters the test flushes itself
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(r.ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO "+table+" SELECT (jsonb_populate_record(r, jsonb_build_object('id', 'kid-' || g))).* FROM "+table+" r, generate_series(1, 20000) g WHERE r.id = $1", string(c.Row.ID))
	exec("ANALYZE " + table)
	read := func() (n int64) {
		t.Helper()
		exec("SELECT pg_stat_force_next_flush()")
		exec("SELECT pg_stat_clear_snapshot()")
		if err := db.QueryRowContext(r.ctx, "SELECT (SELECT SUM(idx_tup_read) FROM pg_stat_user_indexes WHERE relname = $1) + (SELECT seq_tup_read FROM pg_stat_user_tables WHERE relname = $1)", table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if _, err := r.be.Cancel(r.ctx, c.Row.ID); err != nil {
		t.Fatal(err)
	}
	r.clk.Advance(2 * time.Minute)
	for _, want := range []int{1, 0} {
		before := read()
		if cs := r.other(5); len(cs) != want {
			t.Fatalf("the claim ended %d runs, want %d", len(cs), want)
		}
		if n := read() - before; n > 60 {
			t.Fatalf("a claim that ended %d runs read %d rows of 20,000", want, n)
		}
	}
}

// TestALateRenewalKeepsARunFromItsEnd (Postgres; design 6.5): a claim found
// two cancelled runs whose lease was over. While it ends the first, held open
// by a trigger, the second's worker, slow and not dead, renews. The claim
// judges each run again under its lock, so the second keeps running.
func TestALateRenewalKeepsARunFromItsEnd(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	r := newDeadRig(t, enginetest.Postgres(dsn))
	first := r.running(nil)
	r.clk.Advance(time.Second) // so its lease ends first
	second := r.running(nil)
	for _, c := range []backend.Claimed{first, second} {
		if _, err := r.be.Cancel(r.ctx, c.Row.ID); err != nil {
			t.Fatal(err)
		}
	}
	r.clk.Advance(2 * time.Minute)
	table, db := runsTable(enginetest.Postgres(dsn), r.loc), r.s.DB()
	for _, q := range []string{
		"CREATE FUNCTION " + r.loc + "slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$",
		"CREATE TRIGGER slow BEFORE UPDATE ON " + table + " FOR EACH ROW WHEN (NEW.status = 'cancelled' AND NEW.id = '" + string(first.Row.ID) + "') EXECUTE FUNCTION " + r.loc + "slow()",
	} {
		if _, err := db.ExecContext(r.ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP FUNCTION IF EXISTS "+r.loc+"slow() CASCADE") })
	answer := make(chan []journal.Change, 1)
	go func() {
		_, cs, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n2", Lease: time.Minute, LiveWithin: time.Minute})
		if err != nil {
			t.Error(err)
		}
		answer <- cs
	}()
	until(t, r.ctx, "the claim to end the first run", func() bool {
		var n int
		err := db.QueryRowContext(r.ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND query LIKE '%"+table+"%'").Scan(&n)
		return err == nil && n > 0
	})
	if stop, err := r.be.Renew(r.ctx, second.Row.ID, second.Lease, time.Minute); err != nil || !stop {
		t.Fatalf("the late renewal: %v, %v; want it kept, with the cancel request", stop, err)
	}
	if cs := <-answer; len(cs) != 1 || cs[0].Run != first.Row.ID {
		t.Fatalf("the claim answers %+v, want the first run alone", cs)
	}
	if got := r.status(second.Row.ID); got != journal.RunRunning {
		t.Fatalf("the run that was renewed is %s, want running", got)
	}
}

// TestManyDeadRunsAreAllAnswered: more dead runs than one claim ends, renewed
// after the cancel, of a flow the claiming worker serves. Each end is answered
// exactly once, and none of the runs is handed out.
func TestManyDeadRunsAreAllAnswered(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		const n = 40
		for range n {
			c := r.running(nil)
			if _, err := r.be.Cancel(r.ctx, c.Row.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := r.be.Renew(r.ctx, c.Row.ID, c.Lease, time.Minute); err != nil {
				t.Fatal(err)
			}
		}
		r.clk.Advance(2 * time.Minute)
		ended := map[workflow.RunID]int{}
		for range n {
			cs, changes, err := r.be.Claim(r.ctx, planClaim(n))
			if err != nil || len(cs) != 0 {
				t.Fatalf("claim: %d runs handed out, %v", len(cs), err)
			}
			if len(changes) == 0 {
				break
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
		if len(ended) != n {
			t.Fatalf("%d ends answered, want %d", len(ended), n)
		}
	})
}

// TestBadDeadRunsHideNoOther: as many dead runs that cannot be ended as one
// claim takes on, and a healthy one that died after them. The next claim ends
// that one.
func TestBadDeadRunsHideNoOther(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		dead := func() workflow.RunID {
			c := r.running(nil)
			if _, err := r.be.Cancel(r.ctx, c.Row.ID); err != nil {
				t.Fatal(err)
			}
			return c.Row.ID
		}
		for range 16 {
			dead()
		}
		if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+runsTable(e, r.loc)+" SET state = "+ph(e, 1), []byte("not json")); err != nil {
			t.Fatal(err)
		}
		r.clk.Advance(time.Second)
		healthy := dead()
		r.clk.Advance(2 * time.Minute)
		r.other(1)
		if cs := r.other(1); len(cs) != 1 || cs[0].Run != healthy {
			t.Fatalf("the second claim answers %+v, want the healthy run's end", cs)
		}
	})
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

// TestADeadInlinePassIsTimedAsEndsAre: a host's Begin finds the last pass dead. Its
// end is by the database's clock, as the refund before it, not by the host's.
func TestADeadInlinePassIsTimedAsEndsAre(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		s := e.Open(t, e.Loc(t))
		be := s.Backend()
		p, k := planRun(), planRun()
		if _, err := be.Create(ctx, p, k); err != nil {
			t.Fatal(err)
		}
		got := claimID(t, ctx, be, p.ID, k.ID)
		if _, err := be.Cancel(ctx, k.ID); err != nil {
			t.Fatal(err)
		}
		if err := s.Put(ctx, p.ID, got[p.ID].Lease, journal.Record{Key: "refund#0", ID: "refund", Kind: journal.KindDo, Status: journal.StatusDone, Attempt: 1, Compensates: "pay#0"}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Begin(ctx, journal.BeginRequest{Run: k.ID, Flow: "plan", Version: 1, Input: k.Input, InputFP: k.InputFP, Inline: true, Now: time.Now().Add(-time.Minute)}); err != nil {
			t.Fatal(err)
		}
		pv, _ := be.View(ctx, p.ID)
		kv, _ := be.View(ctx, k.ID)
		if kv.LastPass.Before(pv.Records[0].Started) {
			t.Errorf("the run was found dead (%s) after the refund, and is saved as ended %v before it", kv.Status, pv.Records[0].Started.Sub(kv.LastPass))
		}
	})
}
