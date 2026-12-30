package backendtest

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A new child in place of an older one (design 4.7, "The write that makes a new
// child judges the child it replaces"): a backend hands the write every run of
// the tree, and saves what the answers rest on.

func init() {
	register("child/a-new-one-waits-for-the-old-one", newWaitsForOld)
	register("child/a-new-one-asks-what-stands-of-the-old-one", newAsksOfOld)
	register("saved/a-refund-made-while-the-child-still-acted", savedTimes)
}

// anew is the call made again when its child is to be a new one.
func (f *fixture) anew(c backend.Claimed) (backend.Created, error) {
	return f.createOne(f.child(c, "pay#0", "child", journal.WithDecline("kid", 1), func(nr *backend.NewRun) { nr.Parent.Identity = "kid" }))
}

// charged is a call of the claimed child that took money.
func charged(kid backend.Claimed) journal.Record {
	return journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "charge", Status: journal.StatusDone, Definite: true, Attempt: kid.Row.Attempt, Keyed: true,
		Request: kid.Row.Instance + "/charge~h1#0"}
}

// view is the run as an operator sees it, nil when the backend shows none.
func (f *fixture) view(id workflow.RunID) *journal.View {
	f.t.Helper()
	b, ok := f.be.(backend.Viewer)
	if !ok || !backend.Has(f.be, backend.CapView) {
		return nil
	}
	v, err := b.View(f.ctx, id)
	f.no("view", err)
	return &v
}

// newWaitsForOld: NextKey asks a child that still acts to stop and makes a new
// one, which is not made before the old one ended. No run stands for the answer.
// What the old one did until then is asked about, and nothing is changed.
func newWaitsForOld(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	old := f.claimOne("child", fam.child)
	next := journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}
	f.reset(fam.parent, next)
	c := f.claimOne("parent", fam.parent)
	f.putCall(c, "pay#0", "child", "kid")
	for range 2 {
		cr, err := f.anew(c)
		if err != nil || !cr.Stopping || cr.ID != "" || cr.Existing || cr.Unstarted {
			t.Fatalf("a new child while the old one acts: %+v, %v; want no run, still stopping", cr, err)
		}
	}
	f.park(c, "pay#0", "kid")
	f.status(fam.parent, journal.RunWaiting)
	f.no("put", f.be.Put(f.ctx, fam.child, old.Lease, charged(old)))
	f.settle(old, journal.Settlement{Status: journal.RunFailed, Anchor: "charge#0", Err: &journal.SavedError{Msg: "stopped"}})
	f.status(fam.parent, journal.RunQueued) // it asks again now
	c = f.claimOne("parent", fam.parent)
	if _, err := f.anew(c); !errors.Is(err, journal.ErrUnsettled) {
		t.Fatalf("a new child over a charge nobody was asked about: %v, want ErrUnsettled", err)
	}
	if cs := f.claim("n1", 10, "child"); len(cs) != 0 {
		t.Fatalf("run %s was made all the same", cs[0].Row.ID)
	}
	f.settle(c, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "asks", Code: "changed+" + journal.CodeUnsettled}})
	f.reset(fam.parent, next) // said once more, now that it ended
	c = f.claimOne("parent", fam.parent)
	f.putCall(c, "pay#0", "child", "kid")
	if cr, err := f.anew(c); err != nil || cr.ID == "" || cr.ID == fam.child || cr.Existing || cr.Stopping {
		t.Fatalf("a new child after a yes: %+v, %v", cr, err)
	}
}

// newAsksOfOld: a yes to a second charge holds over a reset that says nothing,
// for the run it was given for.
func newAsksOfOld(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	old := f.claimOne("child", fam.child)
	f.no("put", f.be.Put(f.ctx, fam.child, old.Lease, charged(old)))
	f.settle(old, journal.Settlement{Status: journal.RunFailed, Anchor: "charge#0", Err: &journal.SavedError{Msg: "no label"}})
	f.reset(fam.parent, journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}})
	if v := f.view(fam.parent); v != nil && (len(v.Accepted) != 1 || v.Accepted[fam.child] == "") {
		t.Fatalf("the parent holds the yes as %v, want one for run %s", v.Accepted, fam.child)
	}
	f.reset(fam.parent, journal.ResetRequest{From: journal.FromBody})
	c := f.claimOne("parent", fam.parent)
	f.putCall(c, "pay#0", "child", "kid")
	cr, err := f.anew(c)
	if err != nil || cr.ID == "" || cr.ID == fam.child {
		t.Fatalf("a new child after a yes and a second reset: %+v, %v", cr, err)
	}
	if r := f.get(fam.child); r.Attempt != 1 {
		t.Fatalf("the old child is at attempt %d, want it left as it was", r.Attempt)
	}
}

// savedTimes: a refund of a call speaks for a child that ended before the refund
// was made, and for none that ended after it: both times are the backend's.
func savedTimes(t *testing.T, h Harness) {
	for _, after := range []bool{false, true} {
		f := newFixture(t, h)
		fam := family{parent: f.one("parent")}
		fam.pass = f.claimOne("parent", fam.parent)
		fam.child = f.callTo(fam.pass, "pay#0", "child", "kid", nil).ID
		kid := f.claimOne("child", fam.child)
		end := func() {
			f.wait(5 * time.Millisecond)
			f.no("put", f.be.Put(f.ctx, fam.child, kid.Lease, charged(kid)))
			f.settle(kid, journal.Settlement{Status: journal.RunFailed, Anchor: "charge#0", Err: &journal.SavedError{Msg: "no label"}})
			f.wait(5 * time.Millisecond)
		}
		if !after {
			end()
		}
		r := fam.pass.Row
		f.no("put", f.be.Put(f.ctx, fam.parent, fam.pass.Lease,
			journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindCall, Action: "child", Request: "kid", Child: "kid", Status: journal.StatusFailed, Attempt: r.Attempt},
			journal.Record{Key: "refund#0", ID: "refund", Kind: journal.KindDo, Action: "refund", Keyed: true, Definite: true, Status: journal.StatusDone, Attempt: r.Attempt,
				Request: r.Instance + "/refund~h1#0", Compensates: "pay#0"}))
		if after {
			end()
		}
		f.settle(fam.pass, journal.Settlement{Status: journal.RunFailed, Anchor: "pay#0", Err: &journal.SavedError{Msg: "too late"}})
		if v, p := f.view(fam.child), f.view(fam.parent); v != nil {
			for _, x := range p.Records {
				if x.Key == "refund#0" && (x.Started.IsZero() || v.LastPass.IsZero() || v.LastPass.After(x.Started) != after) {
					t.Fatalf("the child ended at %v and its refund was made at %v, want it after that: %v", v.LastPass, x.Started, after)
				}
			}
		}
		err := only(f.be.Reset(f.ctx, fam.parent, f.operator(fam.parent), journal.ResetRequest{From: "pay#0"}))
		var no *journal.ForwardError
		if !errors.As(err, &no) {
			t.Fatalf("a reset over a refund answers %v, want a *journal.ForwardError", err)
		}
		want := map[bool]journal.EffectState{false: journal.EffectGivenBack, true: journal.EffectStands}[after]
		if i := slices.IndexFunc(no.Effects, func(e journal.Effect) bool { return e.Run == fam.child && e.Key == "charge#0" }); i < 0 || no.Effects[i].State != want {
			t.Fatalf("the child charged after the refund: %v; the list says %v, want the charge %s", after, no.Effects, want)
		}
	}
}
