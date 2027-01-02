package backendtest

import (
	"cmp"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// The cases below are about fields that say what a run did, or may have done. A
// backend that loses one of them turns "nobody knows" into "surely nothing
// happened", and money that is still owed into money already sent back. Each
// case reads the field where it has its effect: in the end the parent gets, or
// in the keys the child runs under next.

var savedCases = []testCase{
	{"saved/a-jobs-try-that-may-have-acted", savedUnsureBody},
	{"saved/a-job-that-read-its-key", savedKeyedBody},
	{"saved/a-call-that-may-have-acted-or-has-no-effect", savedCalls},
	{"saved/a-pass-that-never-began-its-body", savedUnbegun},
	{"saved/an-ended-generations-body-and-counts", savedGeneration},
	{"saved/what-was-given-back-is-owed-again", savedOwed},
	{"saved/what-an-older-attempt-did-is-told", savedStood},
	{"saved/a-claim-answers-every-dead-run", savedDead},
	{"saved/a-refund-made-while-the-child-still-acted", savedTimes},
	{"saved/a-refund-is-over-by-the-clock-of-the-store", savedRefundEnd},
}

// bodyNo is a try of a plain job that got a definite no, and bodyAgain one that
// got no reply and is made again.
var (
	bodyNo    = journal.Settlement{Status: journal.RunFailed, BodyDefinite: true, BodyKeyed: true, BodyTries: 1, Err: &journal.SavedError{Msg: "declined"}}
	bodyAgain = journal.Settlement{Status: journal.RunQueued, BodyTries: 1, BodyErr: &journal.SavedError{Msg: "no reply"}}
)

// savedUnsureBody: a try of a plain job may have acted and never read its key.
// That is remembered whatever the next try says, also when the pass gave the run
// back. So the end is no definite no, and the next attempt runs the body under
// the same key.
func savedUnsureBody(t *testing.T, h Harness) {
	for name, first := range map[string]journal.Settlement{"none": {}, "a failed try": bodyAgain, "a pass that gave the run back": {Abandon: true}} {
		f := newFixture(t, h)
		fam := f.family(nil)
		unsure := name != "none"
		if unsure {
			first.BodyUnsure = true
			f.settle(f.claimOne("child", fam.child), first)
		}
		f.settle(f.claimOne("child", fam.child), bodyNo)
		if r := f.get(fam.child); r.BodyUnsure != unsure || !r.BodyDefinite {
			t.Fatalf("%s, then a definite no: the row says unsure %v, definite %v", name, r.BodyUnsure, r.BodyDefinite)
		}
		f.wantEnd(name, f.endOf(fam, fam.pass), !unsure, !unsure)
		if _, err := f.callAgain(f.resetToCall(fam), nil); err != nil {
			t.Fatal(err)
		}
		r := f.get(fam.child)
		if n := r.Declines[journal.BodyKey(r.Instance)]; (n == 0) != unsure {
			t.Fatalf("%s: the job started again has its key raised %d times", name, n)
		}
		if r.BodyUnsure || r.BodyDefinite {
			t.Fatalf("%s: the next attempt begins as unsure %v, definite %v", name, r.BodyUnsure, r.BodyDefinite)
		}
	}
}

// savedKeyedBody: an earlier attempt got no reply, and the next got a definite
// no. When the earlier one read its key too, the no counts for both, since the
// provider saw the same key twice.
func savedKeyedBody(t *testing.T, h Harness) {
	for _, keyed := range []bool{true, false} {
		f := newFixture(t, h)
		fam := f.family(nil)
		f.settle(f.claimOne("child", fam.child), journal.Settlement{Status: journal.RunFailed, BodyKeyed: keyed, BodyTries: 1, Err: &journal.SavedError{Msg: "no reply"}})
		f.wantEnd("no reply", f.endOf(fam, fam.pass), false, false)
		c := f.resetToCall(fam)
		if _, err := f.callAgain(c, nil); err != nil {
			t.Fatal(err)
		}
		f.settle(f.claimOne("child", fam.child), bodyNo)
		f.wantEnd(map[bool]string{true: "both read the key", false: "the first did not"}[keyed], f.endOf(fam, c), keyed, keyed)
	}
}

// savedCalls: a call whose earlier try may have acted is no definite no, whether it
// sends no key or its no came before the key was read. A call with no effect leaves
// nothing behind.
func savedCalls(t *testing.T, h Harness) {
	for name, c := range map[string]struct {
		unsure, noEffect bool
		use              journal.KeyUse
	}{
		"sure":                            {noEffect: true},
		"a no that never read the key":    {noEffect: true, use: journal.KeyUnread},
		"an unsure try":                   {noEffect: true, unsure: true},
		"a key that got no answer":        {noEffect: true, use: journal.KeyOpen},
		"a call with an effect before it": {},
	} {
		f := newFixture(t, h)
		fam := f.family(nil)
		kid := f.claimOne("child", fam.child)
		at := func(id string) journal.Record {
			return journal.Record{
				Key:      id + "#0",
				ID:       id,
				Kind:     journal.KindDo,
				Action:   id,
				Request:  kid.Row.Instance + "/" + id + "~h1#0",
				Keyed:    true,
				Attempt:  1,
				Definite: true,
			}
		}
		look, charge := at("look"), at("charge")
		look.Status, look.NoEffect = journal.StatusDone, c.noEffect
		charge.Status, charge.Unsure, charge.KeyUse = journal.StatusFailed, c.unsure, c.use
		f.noErr("put", f.be.Put(f.ctx, fam.child, kid.Lease, look, charge))
		f.settle(kid, journal.Settlement{Status: journal.RunFailed, Anchor: "charge#0", Err: &journal.SavedError{Msg: "declined", Call: "charge#0"}})
		sure := !c.unsure && c.noEffect && c.use != journal.KeyOpen
		f.wantEnd(name, f.endOf(fam, fam.pass), sure, sure)
	}
}

// savedUnbegun: a claim does not mean that the body began. A child did nothing
// when no pass ever began its body: each gave the run back before that, or found
// its limit full. When an earlier pass did begin it, the child may have done
// something.
func savedUnbegun(t *testing.T, h Harness) {
	for name, before := range map[string]func(f *fixture, kid workflow.RunID){
		"its first pass": nil,
		"after one that gave it back": func(f *fixture, kid workflow.RunID) {
			f.settle(f.claimOne("child", kid), journal.Settlement{Abandon: true, Unbegun: true})
		},
		"after a refused admission": func(f *fixture, kid workflow.RunID) {
			f.limiter()
			other, one := f.claimOne("other", f.createRun("other")), journal.LimitKey{Key: "one", Max: 1}
			if !f.admit(other, nil, one) || f.admit(f.claimOne("child", kid), nil, one) {
				f.t.Fatal("the limit of one let two in, or none")
			}
			f.done(other)
		},
		"after one that began": func(f *fixture, kid workflow.RunID) {
			f.settle(f.claimOne("child", kid), journal.Settlement{Abandon: true})
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, h)
			fam := f.family(nil)
			if before != nil {
				before(f, fam.child)
			}
			f.settle(f.claimOne("child", fam.child), journal.Settlement{Status: journal.RunCancelled, Unbegun: true, Err: &journal.SavedError{Msg: "too late"}})
			nothing := name != "after one that began"
			f.wantEnd(name, f.endOf(fam, fam.pass), nothing, nothing)
		})
	}
}

// savedGeneration: a generation whose body saved no call goes into the history
// with the key of the body, how it ended and whether it read the key, and with
// the number of declines each request ran under.
func savedGeneration(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	kid := f.claimOne("child", fam.child)
	ask := journal.Record{
		Key:      "ask#0",
		ID:       "ask",
		Kind:     journal.KindDo,
		Action:   "ask",
		Request:  kid.Row.Instance + "/ask~h1#0",
		Keyed:    true,
		Attempt:  1,
		Status:   journal.StatusFailed,
		Definite: true,
	}
	f.noErr("put", f.be.Put(f.ctx, fam.child, kid.Lease, ask))
	f.settle(kid, journal.Settlement{Status: journal.RunFailed, Anchor: "ask#0", Err: &journal.SavedError{Msg: "declined", Call: "ask#0"}})
	c := f.resetToCall(fam)
	if _, err := f.callAgain(c, nil); err != nil { // its count is raised
		t.Fatal(err)
	}
	kid = f.claimOne("child", fam.child)
	ask.Attempt = 2
	f.noErr("put", f.be.Put(f.ctx, fam.child, kid.Lease, ask))
	more := nextGeneration(journal.NewInstanceID())
	f.settle(kid, more)
	kid = f.claimOne("child", fam.child) // page 2 is a plain job's body
	more = nextGeneration(journal.NewInstanceID())
	more.BodyKeyed = true
	f.settle(kid, more)
	f.settle(f.claimOne("child", fam.child), bodyNo) // page 3 is declined
	f.wantEnd("page 2 did its work", f.endOf(fam, c), false, false)
	if backend.Has(f.be, backend.CapView) {
		got, err := f.viewer().View(f.ctx, fam.child)
		f.noErr("view", err)
		i := slices.IndexFunc(got.Past, func(s journal.Stretch) bool { return s.Instance == kid.Row.Instance })
		if i < 0 {
			t.Fatalf("no history of page 2's body: %+v", got.Past)
		}
		body := got.Past[i]
		if body.BodyKey != journal.BodyKey(kid.Row.Instance) || body.BodyEnd != journal.BodyDone || !body.BodyKeyed || body.Called {
			t.Fatalf("the history of page 2's body: %+v", got.Past)
		}
		i = slices.IndexFunc(got.Past, func(s journal.Stretch) bool { return s.Attempt == 2 && s.Generation == 1 })
		if i < 0 || got.Past[i].Declines[ask.Request] != 1 || !got.Past[i].Called {
			t.Fatalf("the history of page 1's second attempt: %+v", got.Past)
		}
	}
}

// savedOwed: a refund whose reply was lost stays in the history of its run. A
// pass of the next attempt is told to make it again as it was. A reset that
// would go back over it is refused, as long as no newer record says it was made.
// A run started by a call that gives something back owes everything it did, and
// is not started again after it did something without a key.
func savedOwed(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("order")
	c := f.claimOne("order", id)
	at := func(c backend.Claimed, key string, s journal.Status, of string) journal.Record {
		id := journal.SignalName(key)
		return journal.Record{Key: key, ID: id, Kind: journal.KindDo, Action: id, Keyed: true, Status: s, Definite: s == journal.StatusDone, Attempt: c.Row.Attempt,
			Request: c.Row.Instance + "/" + id + "~h1#0", Compensates: of}
	}
	failed := journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}}
	refund := at(c, "refund#0", journal.StatusFailed, "charge#0")
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, at(c, "charge#0", journal.StatusDone, ""), refund))
	f.settle(c, failed)
	f.reset(id, journal.ResetRequest{From: "refund#0"})
	c = f.claimOne("order", id)
	want := []journal.OwedCall{{Effect: "charge#0", Key: "refund#0", Request: refund.Request, Attempt: 1, Kind: journal.KindDo, Action: refund.Action, Keyed: true}}
	if !slices.Equal(c.Begun.Owed, want) {
		t.Fatalf("the pass is told that it owes %+v, want %+v", c.Begun.Owed, want)
	}
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, at(c, "label#0", journal.StatusFailed, "")))
	f.settle(c, failed)
	for _, from := range []string{"label#0", "charge#0", journal.FromStart} {
		l := f.operatorLease(id)
		f.wantErr("a reset from "+from+" over a refund nobody knows about", errOf(f.be.Reset(f.ctx, id, l, journal.ResetRequest{From: from})), journal.ErrMisuse)
		f.noErr("give the run back", errOf(f.be.Settle(f.ctx, l, journal.Settlement{Run: id, Abandon: true})))
	}
	if r := f.get(id); r.Attempt != 2 || r.Status != journal.RunFailed {
		t.Fatalf("a refused reset left the run %s in attempt %d, want failed in 2", r.Status, r.Attempt)
	}

	fam := family{parent: f.createRun("parent")}
	fam.pass = f.claimOne("parent", fam.parent)
	call := journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindCall, Action: "child", Request: "kid", Child: "kid", Status: journal.StatusWaiting, Attempt: 1, Compensates: "charge#0"}
	f.noErr("put", f.be.Put(f.ctx, fam.parent, fam.pass.Lease, at(fam.pass, "charge#0", journal.StatusDone, ""), call))
	cr, err := f.tryCreate(f.child(fam.pass, "pay#0", "child", "kid", nil))
	f.noErr("create the refund's run", err)
	f.park(fam.pass, "pay#0", "kid")
	kid := f.claimOne("child", cr.ID)
	sent := at(kid, "bank#0", journal.StatusFailed, "")
	f.noErr("put", f.be.Put(f.ctx, cr.ID, kid.Lease, sent))
	f.settle(kid, failed)
	f.reset(cr.ID, journal.ResetRequest{From: "bank#0"})
	kid = f.claimOne("child", cr.ID)
	want = []journal.OwedCall{{Key: "bank#0", Request: sent.Request, Attempt: 1, Kind: journal.KindDo, Action: sent.Action, Keyed: true}}
	if !slices.Equal(kid.Begun.Owed, want) {
		t.Fatalf("the refund's run is told that it owes %+v, want %+v", kid.Begun.Owed, want)
	}
	// Its parent asks for it again. Meanwhile it did something that no key can
	// match, so the write that would start it again refuses: it could give back twice.
	f.noErr("put", f.be.Put(f.ctx, cr.ID, kid.Lease, at(kid, "bank#0", journal.StatusFailed, "")))
	f.reset(fam.parent, journal.ResetRequest{From: "pay#0"})
	c = f.claimOne("parent", fam.parent)
	call.Attempt = c.Row.Attempt
	f.noErr("put", f.be.Put(f.ctx, fam.parent, c.Lease, call))
	bare := at(kid, "cash#0", journal.StatusFailed, "")
	bare.Keyed = false
	f.noErr("put", f.be.Put(f.ctx, cr.ID, kid.Lease, bare))
	f.settle(kid, failed)
	_, err = f.callAgain(c, nil)
	f.wantErr("a refund's run started again after it did something without a key", err, journal.ErrUnsettled)
}

// savedStood: a pass is told which calls an attempt before it did, or may have, under the key they
// still have, and which of them went out with no key. What is known of a call of this attempt is on
// its record, and a request that the provider refused did nothing.
func savedStood(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("order")
	c := f.claimOne("order", id)
	at := func(name string, s journal.Status, definite bool, use journal.KeyUse) journal.Record {
		return journal.Record{Key: name + "#0", ID: name, Kind: journal.KindDo, Action: name, Keyed: true, Status: s, Definite: definite, KeyUse: use,
			Attempt: 1, Request: c.Row.Instance + "/" + name + "~h1#0"}
	}
	if len(c.Begun.Stood) != 0 {
		t.Fatalf("the first pass is told of %v", c.Begun.Stood)
	}
	paid, lost := at("paid", journal.StatusDone, true, ""), at("lost", journal.StatusFailed, false, journal.KeyOpen)
	bare := at("bare", journal.StatusFailed, false, "")
	bare.Keyed = false
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, paid, lost, bare, at("refused", journal.StatusFailed, true, "")))
	f.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
	f.reset(id, journal.ResetRequest{From: "paid#0"})
	c = f.claimOne("order", id)
	want := []journal.StoodCall{
		{Key: "bare#0", Request: bare.Request, Action: "bare", NoKey: true},
		{Key: "lost#0", Request: lost.Request, Action: "lost"},
		{Key: "paid#0", Request: paid.Request, Action: "paid", Done: true},
	}
	got := slices.SortedFunc(slices.Values(c.Begun.Stood), func(a, b journal.StoodCall) int { return cmp.Compare(a.Key, b.Key) })
	if !slices.Equal(got, want) {
		t.Fatalf("the pass is told that %+v stood, want %+v", got, want)
	}
}

// savedDead: every dead run that was asked to cancel is named by the claim that
// ends it, exactly one time, however many there are. A run whose lease was
// renewed is left alone.
func savedDead(t *testing.T, h Harness) {
	f := newFixture(t, h)
	var made []backend.NewRun
	for range 20 { // one claim may end only some of them
		made = append(made, newRun("dead", ""))
	}
	all := f.create(made...)
	held := f.claim("n1", 100, "dead")
	if len(held) != len(all) {
		t.Fatalf("claim took %d runs, want %d", len(held), len(all))
	}
	for _, id := range all {
		f.cancel("a running run", id, false, nil)
	}
	f.wait(f.lease / 2)
	alive := held[0]
	if _, err := f.be.Renew(f.ctx, alive.Row.ID, alive.Lease, 10*f.lease); err != nil {
		t.Fatal(err)
	}
	f.wait(f.lease * 3 / 4)
	ended := map[workflow.RunID]int{}
	claim := func() {
		t.Helper()
		cs, changed, err := f.be.Claim(f.ctx, f.request("n2", 0, "other"))
		if err != nil || len(cs) != 0 {
			t.Fatalf("claim: %v, %v", ids(cs), err)
		}
		for _, c := range changed {
			if c.Status == journal.RunCancelled {
				ended[c.Run]++
			}
		}
	}
	for range len(all) {
		if claim(); len(ended) == len(all)-1 {
			break
		}
	}
	claim() // nothing is left, so it names no run a second time
	for _, id := range all {
		want, status := 1, journal.RunCancelled
		if id == alive.Row.ID {
			want, status = 0, journal.RunRunning
		}
		if ended[id] != want {
			t.Fatalf("the end of run %s was answered %d times, want %d", id, ended[id], want)
		}
		f.wantStatus(id, status)
	}
}

// savedTimes: a refund of a call covers a child that ended before the refund was
// made, and not a charge that began after it. Of a charge that began before it, in a
// child that ended after it, nobody can say. All these times are the time of the backend.
func savedTimes(t *testing.T, h Harness) {
	for _, order := range []struct {
		charged, after bool // the charge began before the refund; the child ended after it
		want           journal.EffectState
	}{
		{true, false, journal.EffectGivenBack},
		{false, true, journal.EffectStands},
		{true, true, journal.EffectMayBeGivenBack},
	} {
		after := order.after
		f := newFixture(t, h)
		fam := family{parent: f.createRun("parent")}
		fam.pass = f.claimOne("parent", fam.parent)
		fam.child = f.callTo(fam.pass, "pay#0", "child", "kid", nil).ID
		kid := f.claimOne("child", fam.child)
		charge := func() {
			f.wait(5 * time.Millisecond)
			f.noErr("put", f.be.Put(f.ctx, fam.child, kid.Lease, chargeRecord(kid)))
			f.wait(5 * time.Millisecond)
		}
		end := func() {
			f.settle(kid, journal.Settlement{Status: journal.RunFailed, Anchor: "charge#0", Err: &journal.SavedError{Msg: "no label"}})
			f.wait(5 * time.Millisecond)
		}
		if order.charged {
			charge()
		}
		if !after {
			end()
		}
		r := fam.pass.Row
		f.noErr("put", f.be.Put(f.ctx, fam.parent, fam.pass.Lease,
			journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindCall, Action: "child", Request: "kid", Child: "kid", Status: journal.StatusFailed, Attempt: r.Attempt},
			journal.Record{Key: "refund#0", ID: "refund", Kind: journal.KindDo, Action: "refund", Keyed: true, Definite: true, Status: journal.StatusDone, Attempt: r.Attempt,
				Request: r.Instance + "/refund~h1#0", Compensates: "pay#0"}))
		f.wait(5 * time.Millisecond) // what comes now is later than the refund
		if !order.charged {
			charge()
		}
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
		err := errOf(f.be.Reset(f.ctx, fam.parent, f.operatorLease(fam.parent), journal.ResetRequest{From: "pay#0"}))
		var no *journal.ForwardError
		if !errors.As(err, &no) {
			t.Fatalf("a reset over a refund answers %v, want a *journal.ForwardError", err)
		}
		if i := slices.IndexFunc(no.Effects, func(e journal.Effect) bool { return e.Run == fam.child && e.Key == "charge#0" }); i < 0 || no.Effects[i].State != order.want {
			t.Fatalf("the charge began before the refund: %v, the child ended after it: %v; the list says %v, want the charge %s", order.charged, after, no.Effects, order.want)
		}
	}
}

// savedRefundEnd: a refund was at work while the child of its call charged, and the host
// that saved its end has a clock that is behind. Nobody knows whether the refund gave that
// charge back. The end is the time of the backend, and stays when it is saved again.
func savedRefundEnd(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapView)
	fam := family{parent: f.createRun("parent")}
	fam.pass = f.claimOne("parent", fam.parent)
	fam.child = f.callTo(fam.pass, "pay#0", "child", "kid", nil).ID
	kid := f.claimOne("child", fam.child)
	r := fam.pass.Row
	behind := r.Created.Add(-time.Hour)
	call := journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindCall, Action: "child", Request: "kid", Child: "kid", Status: journal.StatusFailed, Attempt: r.Attempt}
	refund := journal.Record{Key: "refund#0", ID: "refund", Kind: journal.KindDo, Action: "refund", Keyed: true, Status: journal.StatusRunning, Attempt: r.Attempt,
		Request: r.Instance + "/refund~h1#0", Compensates: "pay#0", Started: behind}
	put := func(recs ...journal.Record) {
		t.Helper()
		f.noErr("put", f.be.Put(f.ctx, fam.parent, fam.pass.Lease, recs...))
		f.wait(5 * time.Millisecond)
	}
	saved := func() journal.Record {
		t.Helper()
		v := f.view(fam.parent)
		i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == refund.Key })
		if i < 0 {
			t.Fatalf("the refund is not in the view: %+v", v.Records)
		}
		return v.Records[i]
	}
	put(call, refund)
	f.noErr("put", f.be.Put(f.ctx, fam.child, kid.Lease, chargeRecord(kid)))
	f.wait(5 * time.Millisecond)
	refund.Status, refund.Definite, refund.Tries, refund.Ended = journal.StatusDone, true, 1, behind.Add(time.Second)
	put(refund)
	first := saved()
	put(refund) // whoever saved it did not hear that it was saved
	if again := saved(); first.Ended.Before(first.Started) || !again.Ended.Equal(first.Ended) {
		t.Fatalf("a refund made at %v is over at %v, and at %v once it was saved again; want one time, not before it was made", first.Started, first.Ended, again.Ended)
	}
	f.settle(kid, journal.Settlement{Status: journal.RunFailed, Anchor: "charge#0", Err: &journal.SavedError{Msg: "no label"}})
	f.settle(fam.pass, journal.Settlement{Status: journal.RunFailed, Anchor: "pay#0", Err: &journal.SavedError{Msg: "too late"}})
	err := errOf(f.be.Reset(f.ctx, fam.parent, f.operatorLease(fam.parent), journal.ResetRequest{From: "pay#0"}))
	var no *journal.ForwardError
	if !errors.As(err, &no) {
		t.Fatalf("a reset over a refund answers %v, want a *journal.ForwardError", err)
	}
	i := slices.IndexFunc(no.Effects, func(e journal.Effect) bool { return e.Run == fam.child && e.Key == "charge#0" })
	if i < 0 || no.Effects[i].State != journal.EffectMayBeGivenBack {
		t.Fatalf("the child charged while the refund was at work; the list says %v, want the charge %s", no.Effects, journal.EffectMayBeGivenBack)
	}
}
