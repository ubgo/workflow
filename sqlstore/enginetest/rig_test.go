package enginetest_test

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// rig is a store of one test's own, with the calls the special rigs share. A
// call ends the test when the store answers an error, so it is made from the
// test's own goroutine; holdRows alone may be called from another.
type rig struct {
	t   *testing.T
	ctx context.Context
	e   enginetest.Engine
	loc string      // where the store is opened
	clk *clock.Fake // nil: the store reads another clock
	s   *sqlstore.Store
	be  *sqlstore.Backend
}

// newRig opens a store on clk; with nil the store keeps its own clock, or the one
// of opts.
func newRig(t *testing.T, ctx context.Context, e enginetest.Engine, clk *clock.Fake, opts ...sqlstore.Option) rig {
	if clk != nil {
		opts = append([]sqlstore.Option{sqlstore.WithClock(clk)}, opts...)
	}
	loc := e.Loc(t)
	s := e.Open(t, loc, opts...)
	return rig{t: t, ctx: ctx, e: e, loc: loc, clk: clk, s: s, be: s.Backend()}
}

// limited is a context that ends with the test, or after d.
func limited(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// add creates the runs in one call.
func (r *rig) add(runs ...backend.NewRun) []backend.Created {
	r.t.Helper()
	cs, err := r.be.Create(r.ctx, runs...)
	if err != nil {
		r.t.Fatal(err)
	}
	return cs
}

// create makes a queued run of the flow.
func (r *rig) create(flow string) workflow.RunID {
	r.t.Helper()
	nr := planRun()
	nr.Flow = flow
	r.add(nr)
	return nr.ID
}

// claim claims up to n runs of the flows for a minute; it may find none.
func (r *rig) claim(n int, flows ...string) []backend.Claimed {
	r.t.Helper()
	cs, _, err := r.be.Claim(r.ctx, claimBy("n1", time.Minute, n, flows...))
	if err != nil {
		r.t.Fatal(err)
	}
	return cs
}

// admit asks for a slot of each key, whose cap is 1.
func (r *rig) admit(c backend.Claimed, keys ...string) bool {
	r.t.Helper()
	a := backend.Admission{Run: c.Row.ID, Lease: c.Lease}
	for _, k := range keys {
		a.Keys = append(a.Keys, journal.LimitKey{Key: k, Max: 1})
	}
	ok, _, err := r.be.Admit(r.ctx, a)
	if err != nil {
		r.t.Fatal(err)
	}
	return ok
}

func (r *rig) settle(c backend.Claimed, s journal.Settlement) {
	r.t.Helper()
	s.Run = c.Row.ID
	if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
		r.t.Fatal(err)
	}
}

// finish settles a claimed run done.
func (r *rig) finish(c backend.Claimed) {
	r.t.Helper()
	r.settle(c, doneSettle)
}

func (r *rig) status(id workflow.RunID) workflow.RunStatus {
	r.t.Helper()
	row, err := r.be.Get(r.ctx, workflow.RunRef{ID: id})
	if err != nil {
		r.t.Fatal(err)
	}
	return row.Status
}

// count reads the one number q asks for.
func (r *rig) count(q string) (n int) {
	r.t.Helper()
	if err := r.s.DB().QueryRowContext(r.ctx, q).Scan(&n); err != nil {
		r.t.Fatal(err)
	}
	return n
}

// countRuns reads how many runs are so.
func (r *rig) countRuns(where string) int {
	r.t.Helper()
	return r.count("SELECT COUNT(*) FROM " + r.e.Table(r.loc, "runs") + " WHERE " + where)
}

// holdRows (Postgres) holds a parent's rows in one of the group tables, as the end
// of a child does, until release is called. A lock it does not get fails the test,
// which goes on.
func (r *rig) holdRows(table string, parent workflow.RunID) (release func()) {
	r.t.Helper()
	tx, err := r.s.DB().BeginTx(context.Background(), nil)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := tx.Exec("SELECT 1 FROM "+r.loc+table+" WHERE parent = $1 FOR UPDATE", string(parent)); err != nil {
		r.t.Error(err)
	}
	return sync.OnceFunc(func() { _ = tx.Rollback() })
}

// deadRig is a store on a fake clock with a running run of a flow.
type deadRig struct{ rig }

func newDeadRig(t *testing.T, e enginetest.Engine) *deadRig {
	clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
	return &deadRig{newRig(t, limited(t, time.Minute), e, clk)}
}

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
	r.add(kids...)
	return ids
}

// waiting is how many statements on the rig's tables wait for a lock.
func (r *deadRig) waiting() (n int) {
	r.t.Helper()
	n, err := lockWaits(r.ctx, r.s.DB(), r.loc)
	if err != nil {
		r.t.Fatal(err)
	}
	return n
}

// called saves a call as a pass does once it named its child.
func (r *deadRig) called(c backend.Claimed, call, key string) {
	r.t.Helper()
	if err := r.be.Put(r.ctx, c.Row.ID, c.Lease, journal.Record{Key: call, ID: journal.SignalName(call), Kind: journal.KindCall,
		Action: "plan", Request: key, Child: key, Status: journal.StatusWaiting, Attempt: c.Begun.Attempt}); err != nil {
		r.t.Fatal(err)
	}
}

func (r *deadRig) busyFamily() (f busyFamily) {
	r.t.Helper()
	f.top = r.running(nil)
	child := func(call string) workflow.RunID {
		putChildCall(r.t, r.ctx, r.be, f.top, call, journal.KindCall)
		nr := childRun(f.top, call, string(f.top.Row.ID)+call, 0, 0)
		r.add(nr)
		return nr.ID
	}
	f.mid = r.take(child("mid#0"))[0]
	got := r.take(r.spawn(f.mid, "many#0", 2, nil)...)
	f.a, f.b = got[0], got[1]
	r.settle(f.a, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}})
	f.side = child("side#0")
	return f
}

// take claims these children, in their order.
func (r *deadRig) take(ids ...workflow.RunID) (out []backend.Claimed) {
	r.t.Helper()
	cs := r.claim(10, "plan", "mid", "kids")
	for _, id := range ids {
		i := slices.IndexFunc(cs, func(c backend.Claimed) bool { return c.Row.ID == id })
		if i < 0 {
			r.t.Fatalf("run %s was not claimed", id)
		}
		out = append(out, cs[i])
	}
	return out
}

// blocked waits until n statements on the rig's tables wait for a lock.
func (r *deadRig) blocked(n int) {
	r.t.Helper()
	for end := time.Now().Add(20 * time.Second); ; { // the question is a round trip: nothing else lies between two
		got := r.waiting()
		if got == n {
			return
		}
		if time.Now().After(end) {
			r.t.Fatalf("%d statements wait for a lock, want %d", got, n)
		}
	}
}

// resetUnder begins a reset of item a that stops where it takes a's end back, after it
// read the top; the top saves a call meanwhile, so the reset must run again once
// it is let go.
func (r *deadRig) resetUnder(ctx context.Context, f busyFamily) (letGo func(), done chan error) {
	r.t.Helper()
	lease, err := r.be.AcquireForOperator(r.ctx, f.a.Row.ID)
	if err != nil {
		r.t.Fatal(err)
	}
	letGo = r.holdRows("group_ends", f.mid.Row.ID)
	done = make(chan error, 1)
	go func() {
		_, err := r.be.Reset(ctx, f.a.Row.ID, lease, journal.ResetRequest{From: journal.FromBody})
		done <- err
	}()
	r.blocked(1)
	if err := r.be.Put(r.ctx, f.top.Row.ID, f.top.Lease, journal.Record{Key: "more#0", ID: "more", Kind: journal.KindDo,
		Action: "x", Status: journal.StatusDone, Attempt: 1}); err != nil {
		r.t.Fatal(err)
	}
	return letGo, done
}

func (r *deadRig) running(edit func(*backend.NewRun)) backend.Claimed {
	r.t.Helper()
	nr := planRun()
	if edit != nil {
		edit(&nr)
	}
	r.add(nr)
	req := planClaim(1)
	req.Holds = func(need string) bool { return need == "hash:k1" }
	cs, _, err := r.be.Claim(r.ctx, req)
	if err != nil || len(cs) != 1 {
		r.t.Fatalf("claim: %d runs, %v", len(cs), err)
	}
	return cs[0]
}

// between makes a running run whose one child waits for n children of its own.
func (r *deadRig) between(n int) (top backend.Claimed, mid workflow.RunID, kids []workflow.RunID) {
	r.t.Helper()
	top = r.running(nil)
	putChildCall(r.t, r.ctx, r.be, top, "c#0", journal.KindCall)
	nr := childRun(top, "c#0", "mid", 0, 0)
	nr.Flow = "mid"
	r.add(nr)
	c := r.take(nr.ID)[0]
	kids = r.spawn(c, "m#0", n, nil)
	r.settle(c, journal.Settlement{Status: journal.RunWaiting})
	return top, nr.ID, kids
}

// free fails the test when a transaction holds one of the runs.
func (r *deadRig) free(what string, ids ...workflow.RunID) {
	r.t.Helper()
	for _, id := range ids {
		if _, err := r.s.DB().ExecContext(r.ctx, "SELECT id FROM "+r.loc+"runs WHERE id = $1 FOR UPDATE NOWAIT", string(id)); err != nil {
			r.t.Errorf("%s holds run %s while it waits for a deeper one: %v", what, id, err)
		}
	}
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

func (r *deadRig) die(id workflow.RunID) {
	r.t.Helper()
	if _, err := r.be.Cancel(r.ctx, id); err != nil {
		r.t.Fatal(err)
	}
	r.clk.Advance(2 * time.Minute)
}

// replace makes a parent and a running child of it, lets before work on the
// child, and resets the parent for a new one.
func (r *deadRig) replace(before func(old backend.Claimed)) replacing {
	r.t.Helper()
	p := r.running(nil)
	out := replacing{deadRig: r, parent: p, key: string(p.Row.ID) + "/kid"}
	r.called(p, "pay#0", out.key)
	nr := childRun(p, "pay#0", out.key, 0, 0)
	r.add(nr)
	out.old = r.take(nr.ID)[0]
	before(out.old)
	r.settle(p, journal.Settlement{Status: journal.RunFailed, Anchor: "pay#0", Err: &journal.SavedError{Msg: "no"}})
	lease, err := r.be.AcquireForOperator(r.ctx, p.Row.ID)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.be.Reset(r.ctx, p.Row.ID, lease, journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}); err != nil {
		r.t.Fatal(err)
	}
	out.parent = r.take(p.Row.ID)[0]
	r.called(out.parent, "pay#0", out.key)
	return out
}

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

// pruneRig is a store on a fake clock whose runs are claimed for 30 seconds.
type pruneRig struct{ rig }

func newPruneRig(t *testing.T, e enginetest.Engine, opts ...sqlstore.Option) *pruneRig {
	clk := clock.NewFake(time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC))
	return &pruneRig{newRig(t, context.Background(), e, clk, opts...)}
}

// claimOne claims the one run of a flow that is due, for 30 seconds.
func (r *pruneRig) claimOne(flow string) backend.Claimed {
	r.t.Helper()
	got, _, err := r.be.Claim(r.ctx, claimBy("n1", 30*time.Second, 1, flow))
	if err != nil || len(got) != 1 {
		r.t.Fatalf("claim of %s: %d runs, %v", flow, len(got), err)
	}
	return got[0]
}

// hold locks runs in a transaction of another client until the returned
// function ends it.
func (r *pruneRig) hold(ids ...workflow.RunID) (release func()) {
	r.t.Helper()
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	for _, id := range ids {
		if _, err := tx.ExecContext(r.ctx, "SELECT id FROM "+r.loc+"runs WHERE id = $1 FOR UPDATE", string(id)); err != nil {
			r.t.Fatal(err)
		}
	}
	return func() { _ = tx.Rollback() }
}

// thinnable is a run of flow whose first generation spawned a child, done, and
// ended by continuing.
func (r *pruneRig) thinnable(flow string) (run, child workflow.RunID) {
	r.t.Helper()
	run = r.add(newRun(flow, flow))[0].ID
	c := r.claimOne(flow)
	if err := r.be.Put(r.ctx, c.Row.ID, c.Lease, journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindSpawn,
		Action: flow + "-kid", Status: journal.StatusWaiting, Attempt: 1}); err != nil {
		r.t.Fatal(err)
	}
	at := journal.Address{Instance: c.Row.Instance, Attempt: 1, Key: "pay#0"}
	kid := newRun(flow+"-kid", "kid")
	kid.Key, kid.LibraryKey, kid.ParentLease, kid.MadeBy = "kid", true, c.Lease, c.Row.ID
	kid.Parent = &journal.Parent{Run: c.Row.ID, Address: at.String(), Identity: "kid", Size: 1}
	kids := r.add(kid)
	r.settle(r.claimOne(flow+"-kid"), doneSettle)
	r.settle(c, journal.Settlement{Status: journal.RunQueued,
		Continue: &journal.Continue{Input: []byte(`{}`), Codec: journal.JSONCodec, Instance: journal.NewInstanceID()}})
	return run, kids[0].ID
}

// done creates a run of key (kept when keep) and settles it done.
func (r *pruneRig) done(key string, keep bool) workflow.RunID {
	r.t.Helper()
	nr := newRun("pr", "pr/"+key)
	nr.Key, nr.KeepKey = key, keep
	id := r.add(nr)[0].ID
	c := r.claimOne("pr")
	if c.Row.ID != id {
		r.t.Fatalf("the claim took run %s, want %s", c.Row.ID, id)
	}
	r.finish(c)
	return id
}

func (r *pruneRig) madeBy(maker, run workflow.RunID) {
	r.t.Helper()
	if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+r.loc+"runs SET made_by = $1 WHERE id = $2", string(maker), string(run)); err != nil {
		r.t.Fatal(err)
	}
}

func (r *pruneRig) lines(id workflow.RunID) (n int) {
	r.t.Helper()
	v, err := r.be.View(r.ctx, id)
	if err != nil {
		r.t.Fatal(err)
	}
	for _, s := range v.Past {
		if s.Pruned != nil {
			n++
		}
	}
	return n
}

func (r *pruneRig) prune(n int) int {
	r.t.Helper()
	got, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), KeysBefore: r.clk.Now().Add(-48 * time.Hour), N: n})
	if err != nil {
		r.t.Fatal(err)
	}
	return got
}

// childOf makes a run the child of another: Prune reads the parent column.
func (r *pruneRig) childOf(parent, child workflow.RunID) {
	r.t.Helper()
	q := "UPDATE " + r.e.Table(r.loc, "runs") + " SET parent = " + ph(r.e, 1) + " WHERE id = " + ph(r.e, 2)
	if _, err := r.s.DB().ExecContext(r.ctx, q, string(parent), string(child)); err != nil {
		r.t.Fatal(err)
	}
}

// wakeRig drives claims and admissions of runs that name two limit keys: the
// shared key "ws" (cap 1) and one of their own.
type wakeRig struct {
	rig
	// ownClock: the test moves the store's clock itself.
	ownClock bool
}

func newWakeRig(t *testing.T, e enginetest.Engine, opts ...sqlstore.Option) *wakeRig {
	return &wakeRig{rig: newRig(t, limited(t, time.Minute), e, nil, opts...), ownClock: len(opts) > 0}
}

// holder makes a run of flow that holds "ws", then n waiters of flows[i%len]
// in order, refused for "ws".
func (r *wakeRig) holder(flow string, waiters ...string) backend.Claimed {
	r.t.Helper()
	r.create(flow)
	h := r.claim(1, flow)
	if len(h) != 1 || !r.admit(h[0], "ws") {
		r.t.Fatal("the holder was not admitted")
	}
	for _, f := range waiters {
		r.create(f)
		if !r.ownClock {
			later(r.t, r.ctx, r.be) // due in this order
		}
		cs := r.claim(1, f)
		if len(cs) != 1 || r.admit(cs[0], "ws") {
			r.t.Fatalf("a waiter of %s: %d claimed, or admitted beside the holder", f, len(cs))
		}
	}
	return h[0]
}
