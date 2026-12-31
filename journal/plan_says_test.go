package journal

import (
	"strings"
	"testing"
)

// Attempt 1 charged, and attempt 2 was refused that charge with another input and gave the
// older one back, but nobody can say whether that refund covers it. A note that says that
// the charge stands would make somebody refund it a second time by hand. The same for a
// charge of a child that was left behind.
func TestANoteTellsWhatMayHaveBeenGivenBack(t *testing.T) {
	const said, other = "may have been given back", "i/pay~hB#0"
	pay := func(k Kind, request string, seq int64, n int, status Status) Record {
		return rec(seq, "pay#0", status, keyed, definite, attempt(n), func(r *Record) { r.Kind, r.Request = k, request })
	}
	refund := rec(3, "refund#0", StatusDone, keyed, undoes("pay#0"), attempt(2))
	mail := rec(4, "mail#0", StatusFailed, keyed, attempt(2))
	for name, k := range map[string]Kind{"pay#0 of attempt 1 is done": KindDo, "left child r_old behind (charge#0": KindCall} {
		was, now := pay(k, "i/pay~hA#0", 1, 1, StatusDone), pay(k, other, 2, 2, StatusFailed)
		v := view(now, refund, mail)
		v.Attempt, v.Past = 2, []Stretch{older(1, was)}
		if k == KindCall {
			v.Past[0].Children = []ChildLink{{Run: "r_old", Record: "pay#0", Identity: was.Request}}
			v.Children = []ChildLink{{Run: "r_new", Record: "pay#0", Identity: other}}
		}
		p, err := PlanReset(v, ResetRequest{From: "mail#0"}, reader(map[RunID]View{
			"r_old": {Run: "r_old", Key: was.Request, Status: RunDone, Generation: 1, Attempt: 1, Records: []Record{does("charge#0", "o/charge", keyed)}},
			"r_new": {Run: "r_new", Key: other, Status: RunFailed, Generation: 1, Attempt: 1},
		}))
		if err != nil {
			t.Fatal(name, err)
		}
		notes := strings.Join(p.Notes, "\n")
		if strings.Contains(notes, "stands") || !strings.Contains(notes, name) || !strings.Contains(notes, said) {
			t.Errorf("notes %q, want %q with %q", notes, name, said)
		}
		listed := false
		for _, e := range p.Effects {
			listed = listed || e.State == EffectMayBeGivenBack && strings.Contains(string(e.State), said)
		}
		if !listed {
			t.Errorf("%s: the effects are %+v", name, p.Effects)
		}
	}
}

// A child charged 90 with no key in attempt 1, and 100 at the same place in attempt 2. Its
// parent starts it again, and both charges have a line. One made again with the input it had
// is the same charge, and has one.
func TestAPlanNamesBothInputsOfACallWithoutAKey(t *testing.T) {
	const old = "charge#0 of attempt 1 is done and stands: it had no key"
	for name, c := range map[string]struct {
		was  string
		both bool
	}{"another input": {"i/charge~hA#0", true}, "the same input": {"i/charge~hB#0", false}} {
		kid := view(rec(2, "charge#0", StatusDone, attempt(2), request("i/charge~hB#0")))
		kid.Run, kid.Key, kid.Attempt = "kid", "id", 2
		kid.Past = []Stretch{older(1, rec(1, "charge#0", StatusDone, request(c.was)))}
		top := view(rec(1, "k#0", StatusFailed, kind(KindCall), request("id")))
		top.Children = []ChildLink{{Run: "kid", Record: "k#0", Identity: "id"}}
		p, err := PlanReset(top, ResetRequest{From: "k#0"}, reader(map[RunID]View{"kid": kid}))
		if err != nil {
			t.Fatal(name, err)
		}
		notes := strings.Join(p.Notes, "\n")
		if strings.Contains(notes, old) != c.both || !strings.Contains(notes, "charge#0 is done, and is made again with no key") {
			t.Errorf("%s: notes %q", name, notes)
		}
	}
}

// A wait for the end of a group takes the signal that the group's children sent. Made again
// together with the group, it waits for the new children; made again alone, it takes it.
func TestAPlanGivesAGroupsSignalToItsOwnWaitOnly(t *testing.T) {
	at := Address{Instance: "i", Attempt: 1, Key: "items#0"}
	key := "~in/" + at.GroupSignal() + "#0"
	v := view(rec(1, "items#0", StatusDone, kind(KindSpawn)),
		rec(2, "all#0", StatusFailed, kind(KindWait), func(r *Record) { r.Action = at.GroupSignal() + " T" }),
		Record{Key: key, ID: at.GroupSignal(), Kind: KindSignal, Seq: 3})
	for from, want := range map[string]string{"items#0": "", "all#0": key} {
		p, err := PlanReset(v, ResetRequest{From: from}, nil)
		if err != nil {
			t.Fatal(from, err)
		}
		if got := p.Again[len(p.Again)-1]; got.Key != "all#0" || got.Signal != want {
			t.Errorf("from %s: %s takes %q, want %q", from, got.Key, got.Signal, want)
		}
	}
}

// A plan tells first of each child that still runs, whether it starts again or becomes a new
// one, and also when every call it saved had a key: the one under way is not saved. A child
// that has ended has no such note.
func TestAPlanTellsFirstOfAChildThatStillRuns(t *testing.T) {
	const again, anew = "child k#0: its run kid may still act", "child k#0 becomes a new one: its run kid may still act"
	for _, status := range []RunStatus{RunQueued, RunRunning, RunWaiting, RunChanged, RunFailed, RunDone} {
		for want, next := range map[string][]string{again: nil, anew: {"k#0"}} {
			kid := view(rec(1, "charge#0", StatusDone, keyed))
			kid.Run, kid.Key, kid.Status = "kid", "id", status
			top := view(rec(1, "mail#0", StatusDone), rec(2, "k#0", StatusFailed, kind(KindCall), request("id")))
			top.Children = []ChildLink{{Run: "kid", Record: "k#0", Identity: "id"}}
			p, err := PlanReset(top, ResetRequest{From: FromStart, NextKey: next}, reader(map[RunID]View{"kid": kid}))
			if err != nil {
				t.Fatal(status, err)
			}
			first := len(p.Notes) > 0 && strings.HasPrefix(p.Notes[0], want)
			if status.isLive() != first || status.isLive() != (p.StillRunning == 1) {
				t.Errorf("%s, NextKey %v: %d still run, and the notes are %q", status, next, p.StillRunning, p.Notes)
			}
		}
	}
}

// A child gave the charge back, first for code that had forgotten the link and then, in
// attempt 2, with it. It is one child and one refund. Attempt 3 asked another child, so
// nothing else of the plan looks at the first one: no note may say that it was left behind
// and that what it did stands. Without the link in attempt 2 it is work like any other.
func TestAPlanDoesNotSayThatARefundWasLeftBehind(t *testing.T) {
	back := func(n int, asks, link string) Record {
		return rec(int64(n+1), "back#0", StatusDone, kind(KindCall), request(asks), attempt(n), undoes(link))
	}
	first := []ChildLink{{Run: "r_back", Record: "back#0", Identity: "i/back"}}
	refund := View{Status: RunDone, Generation: 1, Attempt: 1, Records: []Record{does("refund#0", "b/refund", keyed)}}
	for link, says := range map[string]bool{"charge#0": false, "": true} {
		v := view(rec(1, "charge#0", StatusDone, keyed), back(3, "i/back-other", "charge#0"), rec(5, "mail#0", StatusFailed, keyed, attempt(3)))
		v.Attempt, v.Children = 3, []ChildLink{{Run: "r_other", Record: "back#0", Identity: "i/back-other"}}
		one, two := older(1, back(1, "i/back", "")), older(2, back(2, "i/back", link))
		one.Children, two.Children = first, first
		v.Past = []Stretch{one, two}
		was, other := refund, refund
		was.Run, was.Key, other.Run, other.Key = "r_back", "i/back", "r_other", "i/back-other"
		p, err := PlanReset(v, ResetRequest{From: "mail#0"}, reader(map[RunID]View{"r_back": was, "r_other": other}))
		if err != nil {
			t.Fatal(err)
		}
		if notes := strings.Join(p.Notes, "\n"); strings.Contains(notes, "left child r_back behind") != says {
			t.Errorf("link %q: notes %q, want one on the child: %v", link, notes, says)
		}
	}
}
