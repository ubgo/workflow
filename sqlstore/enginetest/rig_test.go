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

// deadRig is a store on a fake clock with a running run of a flow.
type deadRig struct {
	t   *testing.T
	ctx context.Context
	clk *clock.Fake
	be  *sqlstore.Backend
	s   *sqlstore.Store
	loc string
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
	if _, err := r.be.Create(r.ctx, kids...); err != nil {
		r.t.Fatal(err)
	}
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
	if err := r.be.Put(r.ctx, c.Row.ID, c.Lease, journal.Record{Key: call, ID: journal.SignalName(call), Kind: journal.KindCall, Action: "plan",
		Request: key, Child: key, Status: journal.StatusWaiting, Attempt: c.Begun.Attempt}); err != nil {
		r.t.Fatal(err)
	}
}

func (r *deadRig) busyFamily() (f busyFamily) {
	r.t.Helper()
	f.top = r.running(nil)
	child := func(call string) workflow.RunID {
		putChildCall(r.t, r.ctx, r.be, f.top, call, journal.KindCall)
		nr := childRun(f.top, call, string(f.top.Row.ID)+call, 0, 0)
		if _, err := r.be.Create(r.ctx, nr); err != nil {
			r.t.Fatal(err)
		}
		return nr.ID
	}
	f.mid = r.take(child("mid#0"))[0]
	got := r.take(r.spawn(f.mid, "many#0", 2, nil)...)
	f.a, f.b = got[0], got[1]
	if _, err := r.be.Settle(r.ctx, f.a.Lease, journal.Settlement{Run: f.a.Row.ID, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}}); err != nil {
		r.t.Fatal(err)
	}
	f.side = child("side#0")
	return f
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
	if err := r.be.Put(r.ctx, f.top.Row.ID, f.top.Lease, journal.Record{Key: "more#0", ID: "more", Kind: journal.KindDo, Action: "x", Status: journal.StatusDone, Attempt: 1}); err != nil {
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

// free fails the test when a transaction holds one of the runs.
func (r *deadRig) free(what string, ids ...workflow.RunID) {
	r.t.Helper()
	for _, id := range ids {
		if _, err := r.s.DB().ExecContext(r.ctx, "SELECT id FROM "+r.loc+"runs WHERE id = $1 FOR UPDATE NOWAIT", string(id)); err != nil {
			r.t.Errorf("%s holds run %s while it waits for a deeper one: %v", what, id, err)
		}
	}
}

// holdRows holds a parent's rows in one of the group tables.
func (r *deadRig) holdRows(table string, parent workflow.RunID) (release func()) {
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
	if _, err := r.be.Create(r.ctx, nr); err != nil {
		r.t.Fatal(err)
	}
	out.old = r.take(nr.ID)[0]
	before(out.old)
	if _, err := r.be.Settle(r.ctx, p.Lease, journal.Settlement{Run: p.Row.ID, Status: journal.RunFailed, Anchor: "pay#0", Err: &journal.SavedError{Msg: "no"}}); err != nil {
		r.t.Fatal(err)
	}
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

func (r *deadRig) status(id workflow.RunID) workflow.RunStatus {
	r.t.Helper()
	row, err := r.be.Get(r.ctx, workflow.RunRef{ID: id})
	if err != nil {
		r.t.Fatal(err)
	}
	return row.Status
}

// count reads how many runs are so.
func (r *deadRig) count(e enginetest.Engine, where string) (n int) {
	r.t.Helper()
	if err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+e.Table(r.loc, "runs")+" WHERE "+where).Scan(&n); err != nil {
		r.t.Fatal(err)
	}
	return n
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

func (r *deadRig) finish(c backend.Claimed) {
	r.t.Helper()
	s := doneSettle
	s.Run = c.Row.ID
	if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
		r.t.Fatal(err)
	}
}

func newDeadRig(t *testing.T, e enginetest.Engine) *deadRig {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
	loc := e.Loc(t)
	s := e.Open(t, loc, sqlstore.WithClock(clk))
	return &deadRig{t: t, ctx: ctx, clk: clk, be: s.Backend(), s: s, loc: loc}
}

// claimed is the next pass of a flow's run.
func (r *pruneRig) claimed(flow string) backend.Claimed {
	r.t.Helper()
	got, _, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{flow: {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(got) != 1 {
		r.t.Fatalf("claim of %s: %d runs, %v", flow, len(got), err)
	}
	return got[0]
}

// pruneRig is a backend on a fake clock with a helper that runs one keyed
// run of flow "pr" to done.
type pruneRig struct {
	t   *testing.T
	ctx context.Context
	clk *clock.Fake
	s   *sqlstore.Store
	be  *sqlstore.Backend
	loc string // where the store is opened
}

func (r *pruneRig) settled(c backend.Claimed, s journal.Settlement) {
	r.t.Helper()
	s.Run = c.Row.ID
	if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
		r.t.Fatal(err)
	}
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
	cs, err := r.be.Create(r.ctx, backend.NewRun{ID: journal.NewRunID(), Flow: flow, Instance: journal.NewInstanceID(), Input: []byte(`{}`), InputFP: "sha256:" + flow,
		Codec: "json", KeyHash: "sha256", Version: 1})
	if err != nil {
		r.t.Fatal(err)
	}
	c := r.claimed(flow)
	if err := r.be.Put(r.ctx, c.Row.ID, c.Lease, journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindSpawn, Action: flow + "-kid", Status: journal.StatusWaiting, Attempt: 1}); err != nil {
		r.t.Fatal(err)
	}
	at := journal.Address{Instance: c.Row.Instance, Attempt: 1, Key: "pay#0"}
	kids, err := r.be.Create(r.ctx, backend.NewRun{ID: journal.NewRunID(), Flow: flow + "-kid", Key: "kid", LibraryKey: true, Instance: journal.NewInstanceID(), Input: []byte(`{}`),
		InputFP: "sha256:kid", Codec: "json", KeyHash: "sha256", Version: 1, ParentLease: c.Lease, MadeBy: c.Row.ID,
		Parent: &journal.Parent{Run: c.Row.ID, Address: at.String(), Identity: "kid", Size: 1}})
	if err != nil {
		r.t.Fatal(err)
	}
	r.settled(r.claimed(flow+"-kid"), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	r.settled(c, journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`{}`), Codec: journal.JSONCodec, Instance: journal.NewInstanceID()}})
	return cs[0].ID, kids[0].ID
}

// done creates a run of key (kept when keep) and settles it done.
func (r *pruneRig) done(key string, keep bool) workflow.RunID {
	r.t.Helper()
	cs, err := r.be.Create(r.ctx, backend.NewRun{ID: journal.NewRunID(), Flow: "pr", Key: key, KeepKey: keep, Instance: journal.NewInstanceID(),
		Input: []byte(`{}`), InputFP: "sha256:pr/" + key, Codec: "json", KeyHash: "sha256", Version: 1})
	if err != nil {
		r.t.Fatal(err)
	}
	got, _, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{"pr": {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(got) != 1 || got[0].Row.ID != cs[0].ID {
		r.t.Fatalf("claim: %d runs, %v", len(got), err)
	}
	if _, err := r.be.Settle(r.ctx, got[0].Lease, journal.Settlement{Run: cs[0].ID, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
		r.t.Fatal(err)
	}
	return cs[0].ID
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

func (r *pruneRig) count(q string) (n int) {
	r.t.Helper()
	if err := r.s.DB().QueryRowContext(r.ctx, q).Scan(&n); err != nil {
		r.t.Fatal(err)
	}
	return n
}

// holdGroup locks a run's rows of a group table, as the end of a child does.
func (r *pruneRig) holdGroup(table string, run workflow.RunID) (release func()) {
	r.t.Helper()
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := tx.ExecContext(r.ctx, "SELECT 1 FROM "+r.loc+table+" WHERE parent = $1 FOR UPDATE", string(run)); err != nil {
		r.t.Fatal(err)
	}
	return func() { _ = tx.Rollback() }
}

// childOf makes a run the child of another: Prune reads the parent column.
func (r *pruneRig) childOf(e enginetest.Engine, parent, child workflow.RunID) {
	r.t.Helper()
	q := "UPDATE " + e.Table(r.loc, "runs") + " SET parent = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
	if _, err := r.s.DB().ExecContext(r.ctx, q, string(parent), string(child)); err != nil {
		r.t.Fatal(err)
	}
}

func newPruneRig(t *testing.T, e enginetest.Engine, opts ...sqlstore.Option) *pruneRig {
	clk := clock.NewFake(time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC))
	loc := e.Loc(t)
	s := e.Open(t, loc, append([]sqlstore.Option{sqlstore.WithClock(clk)}, opts...)...)
	return &pruneRig{t: t, ctx: context.Background(), clk: clk, s: s, be: s.Backend(), loc: loc}
}

// wakeRig drives claims and admissions of runs that name two limit keys: the
// shared key "ws" (cap 1) and one of their own.
type wakeRig struct {
	t   *testing.T
	ctx context.Context
	e   enginetest.Engine
	loc string
	s   *sqlstore.Store
	be  *sqlstore.Backend
	// ownClock: the test moves the store's clock itself.
	ownClock bool
}

func (r *wakeRig) create(flow string) workflow.RunID {
	r.t.Helper()
	nr := planRun()
	nr.Flow = flow
	if _, err := r.be.Create(r.ctx, nr); err != nil {
		r.t.Fatal(err)
	}
	return nr.ID
}

// claim claims up to n runs of the flows.
func (r *wakeRig) claim(n int, flows ...string) []backend.Claimed {
	r.t.Helper()
	req := planClaim(n)
	req.Flows = map[string]backend.ServedFlow{}
	for _, f := range flows {
		req.Flows[f] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1}}}
	}
	cs, _, err := r.be.Claim(r.ctx, req)
	if err != nil {
		r.t.Fatal(err)
	}
	return cs
}

func (r *wakeRig) admit(c backend.Claimed, keys ...string) bool {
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

func (r *wakeRig) settle(c backend.Claimed, s journal.Settlement) {
	r.t.Helper()
	s.Run = c.Row.ID
	if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
		r.t.Fatal(err)
	}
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

func newWakeRig(t *testing.T, e enginetest.Engine, opts ...sqlstore.Option) *wakeRig {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	loc := e.Loc(t)
	s := e.Open(t, loc, opts...)
	return &wakeRig{t: t, ctx: ctx, e: e, loc: loc, s: s, be: s.Backend(), ownClock: len(opts) > 0}
}
