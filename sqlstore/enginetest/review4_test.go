package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/ubgo/sqlb/pg"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// before runs fn just before the first query that has part in it and arg among
// its arguments, or before every such query.
type before struct {
	part, arg string
	fn        func()
	every     bool
	once      sync.Once
}

func (b *before) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if b.fn != nil && strings.Contains(d.SQL, b.part) && slices.Contains(d.Args, any(b.arg)) {
		if b.every {
			b.fn()
		} else {
			b.once.Do(b.fn)
		}
	}
	return ctx
}

func (*before) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// traced is the rig's store again, on connections of its own that tr watches.
func (r *deadRig) traced(tr *before) *sqlstore.Backend {
	r.t.Helper()
	db := tracedDB(r.t, tr)
	s, err := sqlstore.Open(db, pg.Dialect{}, sqlstore.WithTablePrefix(r.loc), sqlstore.WithClock(r.clk))
	if err != nil {
		r.t.Fatal(err)
	}
	return s.Backend()
}

// tracedDB is a pool of the test database whose statements tr sees.
func tracedDB(t *testing.T, tr pgx.QueryTracer) *sql.DB {
	t.Helper()
	cfg, err := pgx.ParseConfig(os.Getenv(enginetest.EnvPostgres))
	if err != nil {
		t.Fatal("the test database's address cannot be read") // the error may hold it
	}
	cfg.Tracer = tr
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestASpawnReplacesManyRunningChildren (design 6.2.3): an operator asked for a
// whole Spawn anew while its children still run. Every start writes into the
// child it waits for, and all are answered at once, however many they are.
func TestASpawnReplacesManyRunningChildren(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		for _, n := range []int{1, 20} {
			r := newDeadRig(t, e)
			p := r.running(nil)
			ids := r.spawn(p, "m#0", n, nil)
			for range 3 {
				r.take()
			}
			if got := r.count(e, "flow = 'kids' AND status = 'running'"); got != len(ids) {
				t.Fatal(got)
			}
			if _, err := r.be.Settle(r.ctx, p.Lease, journal.Settlement{Run: p.Row.ID, Status: journal.RunFailed, Anchor: "m#0", Err: &journal.SavedError{Msg: "no"}}); err != nil {
				t.Fatal(err)
			}
			lease, err := r.be.AcquireForOperator(r.ctx, p.Row.ID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.be.Reset(r.ctx, p.Row.ID, lease, journal.ResetRequest{From: "m#0", NextKey: []string{"m#0"}}); err != nil {
				t.Fatal(err)
			}
			p = r.take(p.Row.ID)[0]
			putChildCall(t, r.ctx, r.be, p, "m#0", journal.KindSpawn)
			var kids []backend.NewRun
			for i := range n {
				id := string(p.Row.ID) + "m#0" + strconv.Itoa(i)
				k := childRun(p, "m#0", journal.WithDecline(id, 1), n, i)
				k.Parent.Identity, k.Flow = id, "kids"
				kids = append(kids, k)
			}
			cs, err := r.be.Create(r.ctx, kids...)
			stopping := 0
			for _, c := range cs {
				if c.Stopping {
					stopping++
				}
			}
			if err != nil || stopping != n {
				t.Errorf("n=%d: %d of the starts wait, %v; want all, no error", n, stopping, err)
			}
		}
	})
}

// TestHeldDownRunsTakeNoWake (design 6.8, 6.9): the runs between a dead one and
// the runs below it wait for a slot of a key, and stay held down, since one below
// them cannot be read. The freed slot goes to the run of another tree.
func TestHeldDownRunsTakeNoWake(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		for _, broken := range []bool{false, true} {
			r := newDeadRig(t, e)
			claim := func(n int, flow string) []backend.Claimed {
				req := planClaim(n)
				req.Flows = map[string]backend.ServedFlow{flow: planClaim(1).Flows["plan"]}
				cs, _, err := r.be.Claim(r.ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				return cs
			}
			admit := func(c backend.Claimed) bool {
				ok, _, err := r.be.Admit(r.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: []journal.LimitKey{{Key: "ws", Max: 1, ReleaseWhileWaiting: true}}})
				if err != nil {
					t.Fatal(err)
				}
				return ok
			}
			holder := r.running(nil)
			if !admit(holder) {
				t.Fatal("holder")
			}
			if _, err := r.be.Renew(r.ctx, holder.Row.ID, holder.Lease, 24*time.Hour); err != nil {
				t.Fatal(err)
			}
			top := r.running(nil)
			mids := r.spawn(top, "m#0", 12, func(k *backend.NewRun) { k.Flow = "mid" })
			got := claim(100, "mid")
			var kids []workflow.RunID
			for _, c := range got {
				kids = append(kids, r.spawn(c, "k#0", 20, nil)...)
				if _, err := r.be.Settle(r.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunWaiting}); err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range mids {
				if _, err := r.be.Deliver(r.ctx, id, journal.Record{ID: "go"}); err != nil {
					t.Fatal(err)
				}
			}
			for _, c := range claim(100, "mid") {
				if admit(c) {
					t.Fatal("admitted")
				}
			}
			r.clk.Advance(time.Second)
			out := planRun()
			out.Flow = "mid"
			if _, err := r.be.Create(r.ctx, out); err != nil {
				t.Fatal(err)
			}
			if cs := claim(5, "mid"); len(cs) != 1 || admit(cs[0]) {
				t.Fatal("the outsider")
			}
			r.die(top.Row.ID)
			if broken {
				if _, err := r.s.DB().Exec("UPDATE "+runsTable(e, r.loc)+" SET state = "+ph(e, 1)+" WHERE id = "+ph(e, 2), []byte("{"), string(slices.Max(kids))); err != nil {
					t.Fatal(err)
				}
			}
			r.other(0)
			for _, id := range mids { // writes their rows again
				if _, err := r.be.Deliver(r.ctx, id, journal.Record{ID: "go"}); err != nil && !errors.Is(err, journal.ErrRunEnded) {
					t.Fatal(err)
				}
			}
			r.finish(holder)
			taken := 0
			for range 10 {
				r.clk.Advance(2 * time.Minute)
				for _, c := range claim(5, "mid") {
					if c.Row.ID == out.ID {
						taken++
					}
				}
				if taken > 0 {
					break
				}
			}
			if taken == 0 {
				t.Errorf("broken=%v: the slot is free for 20 minutes and the run of another tree is never handed out", broken)
			}
		}
	})
}

// TestHeldDownOnce (Postgres; design 6.9): a claim that finds a dead family again
// does not write the runs it holds down already.
func TestHeldDownOnce(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	top, mid, kids := r.between(450)
	r.die(top.Row.ID)
	if _, err := r.s.DB().Exec("UPDATE "+r.loc+"runs SET state = $1 WHERE id = $2", []byte("{"), string(slices.Min(kids))); err != nil { // in the first part, so the family stays large
		t.Fatal(err)
	}
	version := func() (v string) {
		r.clk.Advance(2 * time.Minute)
		r.other(0)
		var dead int64
		if err := r.s.DB().QueryRow("SELECT dead_at, xmin::text FROM "+r.loc+"runs WHERE id = $1", string(mid)).Scan(&dead, &v); err != nil || dead != math.MaxInt64 {
			t.Fatalf("the run between is not held down: %d, %v", dead, err)
		}
		return v
	}
	if first, again := version(), version(); first != again {
		t.Fatal("the next claim wrote the run between again")
	}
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

// TestReadsWithoutALockAreOneMoment (Postgres; design 6.5): the old child ended;
// below it G is done and has a detached child D. An operator resets G, which
// cancels D: never, before the new child is asked for, after, or between the
// start's reads of G and D. The start has a question each time; from G as it was
// and D as it is it would see none.
func TestReadsWithoutALockAreOneMoment(t *testing.T) {
	e := pgOnly(t)
	for _, when := range []string{"never", "before", "between", "after"} {
		r := newDeadRig(t, e)
		var g, d workflow.RunID
		x := r.replace(func(old backend.Claimed) {
			putChildCall(t, r.ctx, r.be, old, "g#0", journal.KindCall)
			ng := childRun(old, "g#0", "g", 0, 0)
			ng.Parent.Detached = true
			if _, err := r.be.Create(r.ctx, ng); err != nil {
				t.Fatal(err)
			}
			cg := r.take(ng.ID)[0]
			g = ng.ID
			putChildCall(t, r.ctx, r.be, cg, "d#0", journal.KindCall)
			nd := childRun(cg, "d#0", "d", 0, 0)
			nd.Parent.Detached = true
			if _, err := r.be.Create(r.ctx, nd); err != nil {
				t.Fatal(err)
			}
			d = nd.ID
			r.finish(r.take(d)[0])
			r.finish(cg)
			r.finish(old)
		})
		again := func(id workflow.RunID, from string) {
			l, err := r.be.AcquireForOperator(r.ctx, id)
			if err == nil {
				_, err = r.be.Reset(r.ctx, id, l, journal.ResetRequest{From: from})
			}
			if err != nil {
				t.Errorf("reset: %v", err)
			}
		}
		again(d, journal.FromBody)
		reset := func() { again(g, "d#0") }
		tr := &before{part: "UNION ALL", arg: string(d)}
		if when == "between" {
			tr.fn = reset
		}
		if when == "before" {
			reset()
		}
		y := x
		rig := *x.deadRig
		rig.be = r.traced(tr)
		y.deadRig = &rig
		c, err := y.anew()
		if when == "after" {
			reset()
		}
		if !errors.Is(err, journal.ErrUnsettled) {
			t.Errorf("reset %s: %+v, %v; want the question what became of the old runs", when, c, err)
		}
	}
}

// TestAMoveSeesARunThatChangesStatus (Postgres): a run goes from waiting to queued
// while a move looks for the runs of its pin. The move finds it: an operator goes
// on until the answer is 0.
func TestAMoveSeesARunThatChangesStatus(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	c := r.running(nil)
	id := c.Row.ID
	if _, err := r.be.Settle(r.ctx, c.Lease, journal.Settlement{Run: id, Status: journal.RunWaiting}); err != nil {
		t.Fatal(err)
	}
	be := r.traced(&before{part: "status >=", arg: string(journal.RunWaiting), fn: func() {
		if _, err := r.be.Deliver(r.ctx, id, journal.Record{ID: "go"}); err != nil {
			t.Error(err)
		}
	}})
	if n, err := be.MoveMatching(r.ctx, backend.MoveFilter{Flow: "plan", Pin: 1}, 2, 10); err != nil || n != 1 {
		t.Fatalf("moved %d runs, %v; want 1", n, err)
	}
	if s := r.status(id); s != journal.RunQueued {
		t.Fatalf("the run is %s, want queued: the test did not change it", s)
	}
}

// TestAStartGetsThroughBesideChanges (Postgres): each try of a start finds that
// one more of the runs it read without a lock was written since. It locks those
// in the next try, so it gets through after all of them, more than the tries a
// deadlock is given.
func TestAStartGetsThroughBesideChanges(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	var below []workflow.RunID
	x := r.replace(func(old backend.Claimed) {
		below = r.spawn(old, "m#0", 10, nil)
		for _, c := range r.take(below...) {
			r.finish(c)
		}
		r.finish(old)
	})
	left := slices.Clone(below)
	x.be = r.traced(&before{part: "sha256(state)", arg: string(x.old.Row.ID), every: true, fn: func() {
		if len(left) == 0 {
			return
		}
		if _, err := r.s.DB().Exec("UPDATE "+r.loc+"runs SET state = state || ' '::bytea WHERE id = $1", string(left[0])); err != nil {
			t.Error(err)
		}
		left = left[1:]
	}})
	if c, err := x.anew(); err != nil || c.ID == "" || len(left) > 0 {
		t.Fatalf("the new child: %+v, %v, with %d runs not written", c, err, len(left))
	}
}
