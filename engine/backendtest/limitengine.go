package backendtest

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/a-woken-run-meets-one-that-wants-its-key", limitsWoken)
	register("limits/two-running-flows-swap-keys", limitsSwap)
	register("limits/who-waits-and-who-holds", limitsWho)
	register("limits/a-parent-that-gives-way-blocks-no-child", limitsParent)
	register("limits/a-refusal-leaves-a-moved-run-alone", limitsMovedAside)
	register("limits/a-refusal-leaves-a-continued-run-alone", limitsContinuedAside)
	register("limits/runs-asked-again-let-others-pass", limitsAskedAgain)
}

// limitsWoken: a sleeping run holds one key and gave back the other; the run
// that took it asks for the first and waits. The sleeper wakes and asks for its
// second key: that is where the circle would close (design 6.8).
func limitsWoken(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	kept, lent := journal.LimitKey{Key: "kept", Max: 1}, journal.LimitKey{Key: "lent", Max: 1}
	lent.ReleaseWhileWaiting = true
	sleeper := f.holds("sleeper", kept, lent)
	lent.ReleaseWhileWaiting = false
	taker := f.holds("taker", lent)
	if f.admit(f.claimOne("taker", taker), nil, lent, kept) {
		t.Fatal("a run was admitted under a key a sleeping run holds")
	}
	for round, ended := 0, 0; ended < 2; round++ {
		if round == 10 {
			t.Fatalf("%d of 2 runs ended, the others wait for each other: %s, %s", ended, f.get(sleeper).Status, f.get(taker).Status)
		}
		for _, flow := range []string{"sleeper", "taker"} {
			for _, c := range f.claim("n1", 1, flow) {
				if f.admit(c, nil, kept, lent) {
					f.done(c)
					ended++
				}
			}
		}
	}
}

// swapIn says what a run of limitsSwap holds now and what it goes on with.
type swapIn struct{ Machine, Operator, NextMachine, NextOperator string }

// reach waits until each run has the status. An engine that f.observe hears
// drives them.
func (f *fixture) reach(want workflow.RunStatus, refs ...workflow.RunRef) {
	f.t.Helper()
	for _, ref := range refs {
		f.news.until(f.t, 20*time.Second, "run "+ref.Flow+" is "+string(want)+" (runs wait for each other)", func() bool {
			row, err := f.be.Get(f.ctx, ref)
			f.no("get", err)
			return row.Status == want
		})
	}
}

// limitsSwap runs real flows on an engine: each of two runs holds two keys and
// waits, and then goes on under one of the other's, by ContinueAsNew or because
// an operator moved it to a version with other keys. Both end.
func limitsSwap(t *testing.T, h Harness) {
	for _, how := range []string{"ContinueAsNew", "Move"} {
		t.Run(how, func(t *testing.T) {
			f := newFixture(t, h)
			f.limiter()
			if how == "Move" {
				f.need(backend.CapMove)
			}
			ctx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			sig := workflow.NewSignal[string]("go")
			self := workflow.Ref[swapIn, int]("swap")
			body := func(c workflow.Ctx, v swapIn) (int, error) {
				if v.NextMachine == "" && how == "ContinueAsNew" {
					return 1, nil
				}
				if _, err := workflow.Wait(c, "w", sig); err != nil {
					return 0, err
				}
				if how == "Move" {
					return 1, nil
				}
				return 0, self.ContinueAsNew(c, swapIn{Machine: v.NextMachine, Operator: v.NextOperator})
			}
			v1 := workflow.Define("swap", body, workflow.Accepts(sig), workflow.Version(1)).
				LimitBy(1, func(v swapIn) string { return "machine:" + v.Machine }).
				LimitBy(1, func(v swapIn) string { return "operator:" + v.Operator })
			v2 := workflow.Define("swap", body, workflow.Accepts(sig), workflow.Version(2)).
				LimitBy(1, func(v swapIn) string { return "machine:" + v.NextMachine }).
				LimitBy(1, func(v swapIn) string { return "operator:" + v.NextOperator })
			eng := engine.New(f.be, engine.Poll(5*time.Millisecond), engine.Observe(f.observe))
			w := eng.Worker(engine.ManualVersions())
			f.no("register", w.Register(v1, v2))
			ended := make(chan struct{})
			go func() { defer close(ended); _ = w.Start(ctx) }()
			defer func() { cancel(); <-ended }()
			var refs []workflow.RunRef
			for _, in := range []swapIn{
				{Machine: "m1", Operator: "ann", NextMachine: "m1", NextOperator: "bob"},
				{Machine: "m2", Operator: "bob", NextMachine: "m1", NextOperator: "bob"},
			} {
				hd, err := v1.Start(ctx, eng, in)
				f.no("start", err)
				refs = append(refs, hd.Ref())
			}
			until := func(want workflow.RunStatus) { t.Helper(); f.reach(want, refs...) }
			until(journal.RunWaiting)
			if how == "Move" {
				for _, ref := range refs {
					f.no("move", eng.Move(ctx, ref, 2))
				}
			}
			for _, ref := range refs {
				f.no("send", workflow.Send(ctx, eng, ref, sig, "x"))
			}
			until(journal.RunDone)
		})
	}
}

// limitsParent: a parent under the account's limit waits for a child that needs
// the talk; the talk's holder wakes and needs the account. No refused run could
// open that circle: the parent holds the account "to the end of the run", and
// is not refused. With ReleaseWhileWaiting on the parent's limit all three end,
// which is the way out the guide gives (design 6.8).
func limitsParent(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	account, talk := func(int) string { return "account" }, func(int) string { return "talk" }
	sig := workflow.NewSignal[string]("go")
	child := workflow.Define("child", func(workflow.Ctx, int) (int, error) { return 1, nil }).LimitBy(1, talk)
	parent := workflow.Define("parent", func(c workflow.Ctx, _ int) (int, error) {
		return workflow.Call(c, "child", child, 1)
	}).LimitBy(1, account, workflow.ReleaseWhileWaiting())
	answer := workflow.Define("answer", func(c workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Wait(c, "w", sig)
		return 1, err
	}, workflow.Accepts(sig)).LimitBy(1, talk).LimitBy(1, account, workflow.ReleaseWhileWaiting())
	eng := engine.New(f.be, engine.Poll(5*time.Millisecond), engine.Observe(f.observe))
	w := eng.Worker()
	f.no("register", w.Register(child, parent, answer))
	ended := make(chan struct{})
	go func() { defer close(ended); _ = w.Start(ctx) }()
	defer func() { cancel(); <-ended }()
	q, err := answer.Start(ctx, eng, 1)
	f.no("start", err)
	f.reach(journal.RunWaiting, q.Ref())
	p, err := parent.Start(ctx, eng, 1)
	f.no("start", err)
	f.reach(journal.RunWaiting, p.Ref())
	f.no("send", workflow.Send(ctx, eng, q.Ref(), sig, "x"))
	f.reach(journal.RunDone, q.Ref(), p.Ref())
}

// limitsMovedAside: what a refusal says of the other runs of its key does not
// count for a run moved since it was made. Its keys are those of its old version,
// and the new one may name none: an operator moves it to get it past the limit.
// Not when a run of the old version is refused, and not when one of the new is.
func limitsMovedAside(t *testing.T, h Harness) {
	for _, pin := range []int{1, 2} {
		f := newFixture(t, h)
		lim := f.limiter()
		f.need(backend.CapMove)
		key := journal.LimitKey{Key: "account", Max: 1}
		f.no("set limit", lim.SetLimit(f.ctx, key.Key, backend.MaxRuns(0)))
		start := func(pin int) workflow.RunID {
			r := newRun("post", "")
			r.Version, r.Limits = pin, []journal.LimitKey{key}
			f.wait(time.Millisecond)
			return f.create(r)[0]
		}
		refused, moved := start(pin), start(1)
		f.no("move", f.be.(backend.Mover).Move(f.ctx, moved, 2))
		cs := f.claimAs("n1", "post", 1, backend.ServedVersion{Version: pin})
		if len(cs) != 1 || cs[0].Row.ID != refused {
			t.Fatalf("claim took %v, want the first run", ids(cs))
		}
		if f.admit(cs[0], nil, key) {
			t.Fatal("a run was admitted under MaxRuns(0)")
		}
		cs = f.claimAs("n1", "post", 5, backend.ServedVersion{Version: 2})
		if len(cs) != 1 || cs[0].Row.ID != moved {
			t.Fatalf("claim took %v after a run of version %d was refused, want the moved run, whose version names no limit", ids(cs), pin)
		}
		if !f.admit(cs[0], nil) {
			t.Fatal("the moved run was refused with no key")
		}
	}
}

// limitsContinuedAside: nor for a run that went on with another input
// (ContinueAsNew) since it named its keys: that input may name others.
func limitsContinuedAside(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "account", Max: 1, ReleaseWhileWaiting: true}
	refused := f.claimOne("post", f.one("post"))
	on := f.claimOne("post", f.one("post"))
	if !f.admit(on, nil, key) {
		t.Fatal("the first run of the key was refused")
	}
	f.settle(on, next("i_second"))
	f.no("set limit", lim.SetLimit(f.ctx, key.Key, backend.MaxRuns(0)))
	if f.admit(refused, nil, key) {
		t.Fatal("a run was admitted under MaxRuns(0)")
	}
	cs := f.claim("n1", 5, "post")
	if len(cs) != 1 || cs[0].Row.ID != on.Row.ID {
		t.Fatalf("claim took %v after a run of the key was refused, want the run that went on with another input", ids(cs))
	}
	if !f.admit(cs[0], nil) {
		t.Fatal("a run was refused with no key")
	}
}

// limitsAskedAgain: runs of full keys that are asked again after a delay come
// back behind the runs that are due since before that. At their old place they
// would take every turn when refusing them lasts as long as the delay.
func limitsAskedAgain(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	of := map[workflow.RunID]string{}
	for _, k := range []string{"a", "b", "c"} {
		of[f.one("job")] = k
		f.wait(time.Millisecond)
	}
	free := f.one("job")
	for range 5 {
		cs := f.claim("n1", 1, "job")
		if len(cs) == 0 {
			t.Fatal("no run is due, and one names no limit")
		}
		c := cs[0]
		if c.Row.ID == free {
			return
		}
		f.wait(time.Second) // a slow worker
		ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, RecheckAt: f.now().Add(2 * time.Second),
			Keys: []journal.LimitKey{{Key: of[c.Row.ID], Max: 1}}, Max: map[string]backend.Limit{of[c.Row.ID]: backend.MaxRuns(0)}})
		if f.no("admit", err); ok {
			t.Fatal("a run was admitted under MaxRuns(0)")
		}
	}
	t.Fatal("after 5 refusals the run of no limit had no turn")
}

// limitsWho: a run that waits for a full limit says which, the holders of a key
// can be listed and counted, and each key somebody waits for is found with the
// first of its waiters, however many there are.
func limitsWho(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	a, b := journal.LimitKey{Key: "a", Max: 2}, journal.LimitKey{Key: "b", Max: 1}
	h1, h2, h3 := f.holds("h1", a), f.holds("h2", a), f.holds("h3", b)
	waiter := func(flow string, k journal.LimitKey) workflow.RunID {
		id := f.one(flow)
		if f.admit(f.claimOne(flow, id), nil, k) {
			t.Fatal("a run was admitted past a full limit")
		}
		f.wait(time.Millisecond)
		return id
	}
	first, _, other := waiter("w1", a), waiter("w2", a), waiter("w3", b)
	if r := f.get(first); r.FullKey != "a" || r.Status != journal.RunQueued {
		t.Errorf("the waiting run is %s and names %q, want queued and a", r.Status, r.FullKey)
	}
	if r := f.get(h1); r.FullKey != "" {
		t.Errorf("a holder waits for %q", r.FullKey)
	}
	two := []workflow.RunID{h1, h2}
	slices.Sort(two)
	for _, n := range []int{1, 5} {
		rows, total, err := lim.Holders(f.ctx, "a", n)
		if f.no("holders", err); total != 2 || !slices.Equal(rowIDs(rows), two[:min(n, 2)]) {
			t.Errorf("up to %d holders of a: %v of %d, want %v of 2", n, rowIDs(rows), total, two[:min(n, 2)])
		}
	}
	got := map[string]workflow.RunID{}
	for after := ""; ; { // a page of one key each
		rows, err := lim.Waiters(f.ctx, after, 1)
		f.no("waiters", err)
		if len(rows) == 0 {
			break
		}
		if after = rows[0].FullKey; len(rows) > 1 || got[after] != "" {
			t.Fatalf("a page of one key has %v after %v", rowIDs(rows), got)
		}
		got[after] = rows[0].ID
	}
	if len(got) != 2 || got["a"] != first || got["b"] != other {
		t.Errorf("the first waiters are %v, want a: %s, b: %s", got, first, other)
	}
	c := f.claimOne("h3", h3)
	if !f.admit(c, nil, b) {
		t.Fatal("a holder was refused its own slot")
	}
	f.done(c)
	if rows, total, err := lim.Holders(f.ctx, "b", 5); err != nil || total != 0 || len(rows) != 0 {
		t.Errorf("holders of b after its run ended: %v of %d, %v", rowIDs(rows), total, err)
	}
	c = f.claimOne("w3", other)
	if r := f.get(other); r.FullKey != "" {
		t.Errorf("a claimed run still names %q", r.FullKey)
	}
	if !f.admit(c, nil, b) {
		t.Fatal("the waiter was refused beside a free slot")
	}
}

func rowIDs(rows []backend.RunRow) []workflow.RunID {
	var out []workflow.RunID
	for _, r := range rows {
		out = append(out, r.ID)
	}
	return out
}
