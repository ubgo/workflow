package backendtest

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var oldgenAttemptCases = []testCase{
	{"oldgens/a-failed-call-still-names-its-child", oldgensFailedCall},
	{"oldgens/every-attempt-whatever-came-between", oldgensBetween},
	{"oldgens/a-late-end-goes-with-its-generation", oldgensLateEnd},
	{"oldgens/not-while-an-older-attempt-needs-it", oldgensSettled},
	{"oldgens/a-line-says-what-was-given-back", oldgensGaveBack},
	{"oldgens/what-it-called-stays-as-it-is", oldgensStays},
}

// The harder histories of oldgens.go: resets, late ends and starts again
// between the generations.

// wantLines fails the case unless the history is one line per wanted attempt,
// each given as generation and attempt.
func (f *fixture) wantLines(past []journal.Stretch, want ...[2]int) {
	f.t.Helper()
	said, ok := "", len(past) == len(want)
	for i, s := range past {
		said += fmt.Sprintf(" [generation %d attempt %d, pruned %v, %d records, %d children]", s.Generation, s.Attempt, s.Pruned != nil, len(s.Records), len(s.Children))
		ok = ok && s.Pruned != nil && want[i] == [2]int{s.Generation, s.Attempt}
	}
	if !ok {
		f.t.Fatalf("the history is%s; want one line each for %v", said, want)
	}
}

// oldgensFailedCall: a child that was let go, and whose start again fails for
// good, is named by the call that asked: it stays, and the reset the error names
// starts it.
func oldgensFailedCall(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	top := f.createRun("top")
	g := f.claimOne("top", top)
	par := f.callTo(g, "pay#0", "parent", "par", nil).ID
	f.park(g, "pay#0", "par")
	c := f.claimOne("parent", par)
	kid := f.callTo(c, "pay#0", "child", "kid", detached).ID
	f.noErr("deliver", errOf(f.be.Deliver(f.ctx, kid, journal.Record{ID: "ev", Output: []byte(`1`)})))
	k := f.claimOne("child", kid)
	took := rec("ev#0", journal.StatusDone)
	took.Kind, took.ID, took.Took = journal.KindWait, "ev", f.signals(kid, "ev")[0].Key
	f.noErr("put", f.be.Put(f.ctx, kid, k.Lease, took))
	f.continueAsNew(k)
	f.continueAsNew(c)
	f.wait(time.Second)
	f.prune(10) // the child's first generation; the parent's stays: its child runs
	f.wait(time.Second)
	cut := f.now()
	f.wait(time.Second)
	f.done(f.claimOne("child", kid))
	_, err := p.Prune(f.ctx, backend.PruneRequest{Before: cut, N: 10})
	f.noErr("prune", err)
	if past := f.history(par); len(past) != 1 || past[0].Pruned == nil {
		t.Fatalf("the parent's history is %+v; want its first generation pruned, which lets the child go", past)
	}
	f.done(f.claimOne("parent", par))
	f.reset(top, journal.ResetRequest{From: "pay#0"})
	g = f.claimOne("top", top)
	f.callTo(g, "pay#0", "parent", "par", nil)
	c = f.claimOne("parent", par)
	if cr := f.callTo(c, "pay#0", "child", "kid", nil); !cr.Unstarted {
		t.Fatalf("the child's lost signals do not fail its call: %+v", cr)
	}
	f.wait(time.Second)
	f.prune(10)
	if r := f.get(kid); r.Instance == "" {
		t.Fatal("the child that the parent's call names was pruned")
	}
	f.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}})
	f.reset(par, journal.ResetRequest{From: "pay#0", DropSignals: true})
	c = f.claimOne("parent", par)
	if cr := f.callTo(c, "pay#0", "child", "kid", func(nr *backend.NewRun) { nr.DropSignals = true }); cr.Unstarted || f.get(kid).Attempt != 2 {
		t.Fatalf("the reset with DropSignals does not start the child: %+v", cr)
	}
}

// oldgensBetween: a generation's attempts are one, also when a late end of the
// generation before was kept between them: each leaves its line, and a child of
// each keeps them all.
func oldgensBetween(t *testing.T, h Harness) {
	for _, live := range []bool{false, true} {
		f := newFixture(t, h)
		f.pruner()
		id := f.createRun("parent")
		c := f.claimOne("parent", id)
		kid := f.callTo(c, "pay#0", "child", "kid", detached).ID
		f.continueAsNew(c)
		c = f.claimOne("parent", id)
		if live {
			slow := f.callTo(c, "pay#0", "slow", "slow", nil).ID
			f.park(c, "pay#0", "slow")
			f.claimOne("slow", slow) // it runs on, whatever the reset asks
		} else {
			f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
			f.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}})
		}
		f.reset(id, journal.ResetRequest{From: journal.FromStart})
		f.done(f.claimOne("child", kid)) // its end lands between the attempts of generation 2
		f.continueAsNew(f.claimOne("parent", id))
		f.wait(time.Second)
		f.prune(10)
		past := f.history(id)
		if !live {
			f.wantLines(past, [2]int{1, 1}, [2]int{2, 1}, [2]int{2, 2})
			continue
		}
		lined := func(s journal.Stretch) bool { return s.Pruned != nil }
		if len(past) < 3 || !lined(past[0]) || slices.ContainsFunc(past[1:], lined) {
			t.Fatalf("the history is %+v; want a line for the first generation, and all of the second, whose first attempt has a child that runs", past)
		}
	}
}

// oldgensLateEnd: the end of a child that an earlier attempt of the generation
// started goes with the generation and is no line of its own, whether it came
// before the generation ended or after that. None comes after the prune: every run
// below was final, and stays so (oldgensStays).
func oldgensLateEnd(t *testing.T, h Harness) {
	for _, inside := range []bool{true, false} {
		f := newFixture(t, h)
		f.pruner()
		fam := f.family(nil)
		k := f.claimOne("child", fam.child)
		f.reset(fam.parent, journal.ResetRequest{From: "pay#0"})
		if inside {
			f.settle(k, journal.Settlement{Status: journal.RunCancelled})
		}
		f.continueAsNew(f.claimOne("parent", fam.parent))
		if !inside {
			f.settle(k, journal.Settlement{Status: journal.RunCancelled})
		}
		f.wait(time.Second)
		f.prune(10)
		f.wantLines(f.history(fam.parent), [2]int{1, 1}, [2]int{1, 2})
	}
}

// oldgensSettled: a generation that made a request an older attempt left
// unknown says what became of it, so it stays while that attempt does, and what
// stands of the run does not change with a prune.
func oldgensSettled(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	fam := f.family(nil)
	k := f.claimOne("child", fam.child)
	charge := rec("charge#0", journal.StatusFailed)
	charge.Kind, charge.Request, charge.Keyed = journal.KindDo, "charge", true
	f.noErr("put", f.be.Put(f.ctx, fam.child, k.Lease, charge)) // nobody knows
	f.continueAsNew(k)
	k = f.claimOne("child", fam.child)
	read := rec("r#0", journal.StatusDone)
	read.ReadOnly = true
	f.noErr("put", f.be.Put(f.ctx, fam.child, k.Lease, read))
	f.done(k)
	_, err := f.callAgain(f.resetToCall(fam), nil)
	f.noErr("the call made again", err)
	k = f.claimOne("child", fam.child)
	charge.Attempt, charge.Definite = 2, true
	f.noErr("put", f.be.Put(f.ctx, fam.child, k.Lease, charge)) // the same key: a definite no
	f.continueAsNew(k)
	if v := f.view(fam.child); v == nil {
		t.Skip("the backend shows no whole run")
	} else if s := v.Stands(); len(s) != 0 {
		t.Fatalf("before the prune %+v stands: the case shows nothing", s)
	}
	f.wait(time.Second)
	f.prune(10)
	if past := f.history(fam.child); len(past) == 0 || past[0].Attempt != 1 || past[0].Pruned != nil || len(past[0].Records) != 1 {
		t.Fatalf("the history is %+v; want the attempt from before the start again whole", past)
	}
	if s := f.view(fam.child).Stands(); len(s) != 0 {
		t.Fatalf("after the prune %+v stands, of a charge that a later no settled", s)
	}
}

// oldgensGaveBack: the line says that something was given back, or may have
// been, by the attempt itself, by a run any depth below it, or by a generation
// of one that was pruned before; and a run it says so of is not started again
// over it.
func oldgensGaveBack(t *testing.T, h Harness) {
	call := func(key, of string, attempt int, s journal.Status, definite bool) journal.Record {
		return journal.Record{
			Key:         key,
			ID:          journal.SignalName(key),
			Kind:        journal.KindDo,
			Action:      "act",
			Request:     "req-" + key,
			Keyed:       true,
			Compensates: of,
			Attempt:     attempt,
			Status:      s,
			Definite:    definite,
		}
	}
	pay := call("pay#0", "", 1, journal.StatusDone, false)
	f := newFixture(t, h)
	p := f.pruner()
	for i, tc := range []struct {
		name   string
		refund journal.Record
		want   bool
	}{
		{"done", call("refund#0", "pay#0", 1, journal.StatusDone, false), true},
		{"unknown", call("refund#0", "pay#0", 1, journal.StatusFailed, false), true},
		{"a definite no", call("refund#0", "pay#0", 1, journal.StatusFailed, true), false},
		{"no refund", call("refund#0", "", 1, journal.StatusDone, false), false},
	} {
		for depth := range 4 { // 3: the run below is two down, and its own generation was pruned before
			flow := func(d int) string { return fmt.Sprintf("flow-%d-%d-%d", i, depth, d) } // of its own: the runs before still wait
			id := f.createRun(flow(0))
			f.continueAsNew(f.claimOne(flow(0), id)) // a generation that did nothing
			passes := []backend.Claimed{f.claimOne(flow(0), id)}
			for d := range min(depth, 2) {
				kid := f.callTo(passes[d], "kid#0", flow(d+1), "kid", nil).ID
				passes = append(passes, f.claimOne(flow(d+1), kid))
			}
			last := passes[len(passes)-1]
			f.noErr("put", f.be.Put(f.ctx, last.Row.ID, last.Lease, pay, tc.refund))
			if depth == 3 {
				f.continueAsNew(last)
				f.wait(time.Second)
				_, err := p.Prune(f.ctx, backend.PruneRequest{Before: f.now(), N: 10})
				f.noErr("prune", err)
				if past := f.history(last.Row.ID); len(past) != 1 || past[0].Pruned == nil {
					t.Fatalf("%s, %d down: the history is %+v, want a line", tc.name, depth, past)
				}
				passes[2] = f.claimOne(flow(2), last.Row.ID)
			}
			for i := len(passes) - 1; i > 0; i-- {
				f.done(passes[i])
			}
			f.continueAsNew(passes[0])
			f.wait(time.Second)
			f.prune(10)
			past := f.history(id)
			if len(past) != 2 || past[0].Pruned == nil || past[1].Pruned == nil || past[0].Pruned.GaveBack {
				t.Fatalf("%s, %d down: the history is %+v, want two lines, the first with nothing given back", tc.name, depth, past)
			}
			if got := past[1].Pruned.GaveBack; got != tc.want {
				t.Fatalf("%s, %d down: the line says given back %v, want %v", tc.name, depth, got, tc.want)
			}
		}
	}
	fam := f.family(nil)
	k := f.claimOne("child", fam.child)
	f.noErr("put", f.be.Put(f.ctx, fam.child, k.Lease, pay, call("refund#0", "pay#0", 1, journal.StatusDone, false)))
	f.continueAsNew(k)
	f.wait(time.Second)
	f.prune(10)
	f.done(f.claimOne("child", fam.child))
	refused := func(id workflow.RunID, from, why string) {
		t.Helper()
		l := f.operatorLease(id)
		var no *journal.ForwardError
		if _, err := f.be.Reset(f.ctx, id, l, journal.ResetRequest{From: from}); !errors.As(err, &no) {
			t.Fatalf("%s: %v; want the reset refused", why, err)
		}
		f.noErr("give the run back", errOf(f.be.Settle(f.ctx, l, journal.Settlement{Run: id, Abandon: true})))
	}
	refused(fam.parent, "pay#0", "a child whose pruned generation gave something back")
}

// oldgensStays: a run let go by a pruned generation, and one below it, stays as
// it is, so the line above says for good what they came to: no operator starts it
// again on its own. That holds as well once the run between them is pruned.
func oldgensStays(t *testing.T, h Harness) {
	for _, between := range []string{"stays", "goes"} {
		f := newFixture(t, h)
		id := f.createRun("above")
		c := f.claimOne("above", id)
		mid := f.callTo(c, "kid#0", "between", "kid", detached).ID
		k := f.claimOne("between", mid)
		low := f.callTo(k, "sub#0", "below", "sub", detached).ID
		f.continueAsNew(c)
		var cut time.Time
		if between == "goes" {
			f.done(k)
			cut = f.pastNow()
		} else {
			cut = f.pastNow()
			f.done(k)
		}
		f.done(f.claimOne("below", low))
		again := func(run workflow.RunID) error {
			l := f.operatorLease(run)
			_, err := f.be.Reset(f.ctx, run, l, journal.ResetRequest{From: journal.FromBody})
			if err != nil {
				f.noErr("give the run back", errOf(f.be.Settle(f.ctx, l, journal.Settlement{Run: run, Abandon: true})))
			}
			return err
		}
		if between == "stays" { // nothing is pruned yet
			f.noErr("the reset of a run whose caller is whole", again(low))
			f.done(f.claimOne("below", low))
		}
		f.pruneTo(cut)
		if past := f.history(id); len(past) == 0 || past[0].Pruned == nil {
			t.Fatalf("the history is %+v, want a line", past)
		}
		runs := []workflow.RunID{low, mid}
		if between == "goes" {
			runs = runs[:1]
			if f.get(mid).Instance != "" {
				t.Fatal("the run between is still there: the case shows nothing")
			}
		}
		for _, run := range runs {
			if err := again(run); !errors.Is(err, journal.ErrMisuse) {
				t.Fatalf("the run between %s: the reset of %s, of a generation that was pruned: %v; want it refused", between, run, err)
			}
		}
		if v := f.view(runs[len(runs)-1]); v != nil && !v.LetGo {
			t.Fatalf("the run between %s: the view of the run let go does not say so", between)
		}
	}
}

// pastNow is a time after all that was done and before what follows.
func (f *fixture) pastNow() time.Time {
	f.wait(time.Second)
	defer f.wait(time.Second)
	return f.now()
}

// pruneTo prunes what ended before the time.
func (f *fixture) pruneTo(before time.Time) {
	f.t.Helper()
	_, err := f.pruner().Prune(f.ctx, backend.PruneRequest{Before: before, N: 10})
	f.noErr("prune", err)
}
