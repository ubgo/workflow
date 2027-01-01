package journal

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// refused is what a run says when a call was refused for good, after what is in st.
func refused(st *RunState) SavedError {
	st.Err = &SavedError{Msg: "no courier", Code: codePermanent}
	st.sayWhatIsLeft()
	return *st.Err
}

// Generation 1 charged, and gave the charge back or not. A prune takes away what can be
// read of it, and not what became of it: the run says the same before and after.
func TestAPruneKeepsWhetherSomethingWasLeft(t *testing.T) {
	old := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for name, back := range map[string]bool{"given back": true, "not given back": false} {
		records := []*Stored{{Rev: 1, Record: does("charge#0", "i/charge", keyed)}}
		if back {
			records = append(records, &Stored{Rev: 2, Record: does("refund#0", "i/refund", keyed, undoes("charge#0"))})
		}
		st := &RunState{}
		st.Run, st.Status, st.Attempt = "r", RunWaiting, 1
		st.FirstInstance, st.Instance, st.Generation = "i", "j", 2
		st.Past = []*PastState{{Instance: "i", Generation: 1, Attempt: 1, Records: records, Offerable: true, Called: true, Ended: old}}
		says := func(when string) {
			t.Helper()
			if got := refused(st); (got.Code == codePermanent) != back {
				t.Errorf("%s, %s the prune: %+v", name, when, got)
			}
		}
		says("before")
		none := func([]RunID) (bool, error) { return false, nil }
		if out, err := PruneOld(st, old.Add(time.Hour), Below{Final: none, GaveBack: none}); err != nil || len(out.Instances) != 1 {
			t.Fatalf("%s: pruned %+v, %v", name, out, err)
		}
		says("after")
	}
}

// A Call whose Timeout passed never told what its child did. The child may have gone on
// after the refund, so nobody can say that all of it was given back.
func TestARefundOfACallNobodyHeardOfMayBeTooEarly(t *testing.T) {
	for name, heard := range map[string]bool{"it told that it failed": true, "its Timeout passed": false} {
		call := does("pay#0", "kid", kind(KindCall), func(r *Record) {
			r.Status, r.Definite, r.Err = StatusFailed, false, &SavedError{Msg: "failed"}
			if heard {
				r.Err.End = &ChildEnd{Status: RunFailed}
			}
		})
		st := &RunState{}
		st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "r", RunFailed, 1, "i", 1
		st.Calls = map[string]*Stored{"pay#0": {Record: call}, "refund#0": {Record: does("refund#0", "i/refund", undoes("pay#0"))}}
		if got := refused(st); (got.Code == codePermanent) != heard || !heard && !strings.Contains(got.Msg, "not given back: pay#0") {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

// A child that cannot start again did something before, all the same. Its end says what of
// that a refund of the new call does not speak for, as the end of a child that ran does.
func TestAChildThatCannotStartAgainTellsWhatItLeft(t *testing.T) {
	for _, sh := range shapes {
		t.Run(sh.name, func(t *testing.T) {
			item := "" // a Spawn tells of which of its children it speaks
			if sh.size > 0 {
				item = "key/"
			}
			for name, c := range map[string]struct {
				did    []Record
				untold []string
			}{
				"it only read": {[]Record{does("look#0", "i/look", func(r *Record) { r.NoEffect = true })}, nil},
				"it could not give it back": {[]Record{does("ten#0", "i/ten", keyed),
					does("back#0", "i/back", keyed, undoes("ten#0"), func(r *Record) { r.Status = StatusFailed })}, []string{item + "g2/ten#0 (it may have been given back)"}},
			} {
				w := newWorld(t, sh)
				w.create(w.req)
				w.thinned()
				l := w.work("k")
				for _, r := range c.did {
					w.no(w.st.Put(bg, "k", l, r))
				}
				w.settle("k", l, Settlement{Status: RunDone, Output: []byte(`1`), Codec: JSONCodec})
				w.resetParent()
				b := w.create(w.req)
				ends := w.ends()
				if !b.Unstarted || len(ends) != 1 {
					t.Fatalf("setting: %+v, ends %+v", b, ends)
				}
				if e := ends[0]; e.NothingLeft != (c.untold == nil) || !slices.Equal(e.Untold, c.untold) {
					t.Errorf("%s: nothing left %v, untold %q, want %q", name, e.NothingLeft, e.Untold, c.untold)
				}
			}
			w := newWorld(t, sh)
			wasPruned(w)
			w.create(w.req)
			if ends := w.ends(); len(ends) != 1 || ends[0].NothingLeft || !slices.Equal(ends[0].Untold, []string{item + "the work of run gone (it may have been given back)"}) {
				t.Errorf("a run that is gone: %+v", ends)
			}
		})
	}
}

// The call of attempt 1 heard that its child may have left something. The child ran again
// for attempt 2 and told that nothing is left, in any attempt of it: the last word stands.
func TestTheLastWordOfAChildSpeaksForItsOlderCalls(t *testing.T) {
	for name, nothing := range map[string]bool{"nothing left": true, "something left": false} {
		link := []ChildLink{{Run: "k", Record: "pay#0"}}
		old := does("pay#0", "kid", kind(KindCall))
		last := does("pay#0", "kid", kind(KindCall), func(r *Record) { r.Attempt, r.NothingLeft = 2, nothing })
		st := &RunState{}
		st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "r", RunFailed, 2, "i", 1
		st.Calls, st.Children = map[string]*Stored{"pay#0": {Record: last}}, link
		st.Past = []*PastState{{Instance: "i", Generation: 1, Attempt: 1, Records: []*Stored{{Record: old}}, Children: link}}
		if got := refused(st); (got.Code == codePermanent) != nothing {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

// A Spawn whose children did not all end has told nothing yet, so they count as left.
func TestChildrenThatGoOnCountAsLeft(t *testing.T) {
	st := &RunState{}
	st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "r", RunFailed, 1, "i", 1
	st.Calls = map[string]*Stored{"mail#0": {Record: does("mail#0", "", kind(KindSpawn))}}
	if got := refused(st); got.Code == codePermanent || !strings.Contains(got.Msg, "not given back: mail#0") {
		t.Errorf("%+v", got)
	}
}

// What an older attempt left is named with its attempt: the call of that name in the newest
// one is another, and may have been given back.
func TestAnErrorNamesTheAttemptThatLeftSomething(t *testing.T) {
	charge := func(attempt int, seq int64, request string) *Stored {
		return &Stored{Record: does("charge#0", request, keyed, func(r *Record) { r.Attempt, r.Seq = attempt, seq })}
	}
	st := &RunState{}
	st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "r", RunFailed, 2, "i", 1
	st.Past = []*PastState{{Instance: "i", Generation: 1, Attempt: 1, Records: []*Stored{charge(1, 1, "i/old")}}}
	st.Calls = map[string]*Stored{"refund#0": {Record: does("refund#0", "i/refund", keyed, undoes("charge#0"), func(r *Record) { r.Attempt, r.Seq = 2, 9 })}}
	st.Calls["charge#0"] = charge(2, 8, "i/new")
	if msg := refused(st).Msg; !strings.HasSuffix(msg, "; not given back: charge#0 of attempt 1") {
		t.Errorf("%q, want it to name the charge of attempt 1 alone", msg)
	}
	delete(st.Calls, "refund#0")
	if msg := refused(st).Msg; !strings.HasSuffix(msg, "; not given back: charge#0, charge#0 of attempt 1") {
		t.Errorf("%q, want it to name both charges", msg)
	}
	child := does("charge#0", "kid", kind(KindCall), func(r *Record) { r.Seq = 1 })
	st.Past[0].Records[0] = &Stored{Record: child}
	st.Calls = map[string]*Stored{}
	below := remains{Stand: Stand{Record: child, Generation: 1, Attempt: 1}, below: []string{"card#0"}}
	if names, _ := st.view().namesOf([]remains{below}); !slices.Equal(names, []string{"charge#0 of attempt 1/card#0"}) {
		t.Errorf("what its child left is named %q", names)
	}
}

// A Spawn was made again in the next attempt, and its children are left in both. The error
// says its name once, so that it hides nothing else, and counts what it does not name.
func TestAnErrorNamesEachThingOnce(t *testing.T) {
	spawn := func(attempt int, seq int64) *Stored {
		return &Stored{Record: does("ship#0", "", kind(KindSpawn), func(r *Record) { r.Attempt, r.Seq = attempt, seq })}
	}
	for _, others := range [][]string{{"charge"}, {"charge", "mail", "print"}} {
		st := &RunState{}
		st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "r", RunFailed, 2, "i", 1
		st.Calls = map[string]*Stored{"ship#0": spawn(2, 9)}
		st.Past = []*PastState{{Instance: "i", Generation: 1, Attempt: 1, Records: []*Stored{spawn(1, 1)}}}
		for i, id := range others {
			st.Calls[id+"#0"] = &Stored{Record: does(id+"#0", "i/"+id, keyed, func(r *Record) { r.Attempt, r.Seq = 2, int64(10+i) })}
		}
		msg := refused(st).Msg
		names := strings.Split(strings.TrimSuffix(msg[strings.LastIndex(msg, ": ")+2:], " and 1 more"), ", ")
		for i, name := range names { // nobody heard of the children of ship#0, so it may be back
			bare, aside := cutAside(name)
			if (aside != "") != (bare == "ship#0") {
				t.Errorf("%q, want a doubt about ship#0 alone", msg)
			}
			names[i] = bare
		}
		slices.Sort(names)
		if len(slices.Compact(slices.Clone(names))) != len(names) || len(names) != min(1+len(others), mostLeft) || !slices.Contains(names, "ship#0") && len(others) == 1 ||
			strings.HasSuffix(msg, " and 1 more") != (len(others) == 3) {
			t.Errorf("%q, want each of ship#0 and %v once", msg, others)
		}
	}
}

// A run gave back the call of a child, which had told of one thing more that it left. The run is
// given back too, by a caller that heard of it. What the run tells of that thing, and what the
// caller then says, has the doubt that Standings has.
func TestANameFromTwoLevelsDownKeepsTheDoubt(t *testing.T) {
	const identity, thing = "p/card", "card#0/pay#0 of attempt 1"
	untold := func(r *Record) { r.Kind, r.Request, r.Untold = KindCall, identity, []string{"pay#0 of attempt 1"} }
	kid := View{Run: "kid", Key: identity, Status: RunDone, Instance: "k", Generation: 1, Attempt: 2, Parent: &Parent{Run: "r", Identity: identity},
		Past: []Stretch{{Instance: "k", Generation: 1, Attempt: 1, Called: true, Records: []Record{does("pay#0", "k/pay", keyed)}}}}
	for name, c := range map[string]struct {
		status   RunStatus
		isBack   bool // the run gave the call back itself
		isCaller bool // somebody gave the run back
		want     Undone
	}{
		"it failed, and gave the call back":    {RunFailed, true, true, UndoneUnknown},
		"it failed, and did not":               {RunFailed, false, true, UndoneUnknown},
		"it is done, and gave the call back":   {RunDone, true, true, UndoneUnknown},
		"it is done, and did not":              {RunDone, false, true, ""},
		"nobody gave it back":                  {RunFailed, false, false, ""},
		"it gave the call back, and nobody it": {RunDone, true, false, ""},
	} {
		mid := view(rec(1, "card#0", StatusDone, untold))
		if c.isBack {
			mid.Records = append(mid.Records, rec(2, "back#0", StatusDone, keyed, undoes("card#0")))
		}
		mid.Status, mid.Parent, mid.Children = c.status, &Parent{Run: "top", Identity: "t/mid"}, []ChildLink{{Run: "kid", Record: "card#0", Identity: identity}}
		mid.Key = "t/mid"
		top := view(rec(1, "mid#0", StatusDone, func(r *Record) { r.Kind, r.Request = KindCall, "t/mid" }))
		if c.status == RunFailed {
			top.Records[0].Status, top.Records[0].Err = StatusFailed, &SavedError{Msg: "no"}
		}
		if c.isCaller {
			top.Records = append(top.Records, rec(2, "refund#0", StatusDone, keyed, undoes("mid#0")))
		}
		top.Run, top.Children = "top", []ChildLink{{Run: "r", Record: "mid#0", Identity: "t/mid"}}
		word, found := Undone(""), false
		if err := Standings(reader(map[RunID]View{"top": top, "r": mid, "kid": kid}), "top", func(s Standing) error {
			if s.Record.Key == "pay#0" {
				word, found = s.Word, true
			}
			return nil
		}); err != nil || !found || word != c.want {
			t.Errorf("setting: %s: Standings says %q of it, found %v, %v, want %q", name, word, found, err, c.want)
			continue
		}
		if !c.isCaller {
			continue
		}
		names, _ := mid.namesOf(mid.untold(mid.Stands()))
		want := []string{thing}
		if c.want != "" {
			want = []string{thing + " (it may have been given back)"}
		}
		if !slices.Equal(names, want) {
			t.Errorf("%s: the run tells its caller of %q, want %q", name, names, want)
		}
	}
}

// An end that an older version sent does not say whether what is left may have been given
// back. Nobody knows, so the error does not say flatly that it stands.
func TestAnEndThatDoesNotSayLeavesADoubt(t *testing.T) {
	for _, c := range []struct {
		ends []ChildEnd
		want LeftState
	}{
		{[]ChildEnd{{Status: RunDone}}, LeftDoubt},
		{[]ChildEnd{{Status: RunDone, Left: LeftStands}}, LeftStands},
		{[]ChildEnd{{Status: RunDone}, {Status: RunDone, Left: LeftStands}}, LeftPart},
		{[]ChildEnd{{Status: RunFailed, NothingLeft: true}, {Status: RunDone, Left: LeftStands}}, LeftPart},
		{[]ChildEnd{{Status: RunFailed, NoEffect: true, NothingLeft: true}, {Status: RunDone, Left: LeftStands}}, LeftStands},
		{[]ChildEnd{{Status: RunFailed, NothingLeft: true}}, ""},
		{[]ChildEnd{{Status: RunDone, Left: LeftUnknown}}, LeftUnknown},
		{[]ChildEnd{{Status: RunDone, Left: LeftUnknown}, {Status: RunDone, Left: LeftStands}}, LeftSome},
		{[]ChildEnd{{Status: RunDone, Left: LeftUnknown}, {Status: RunDone, Left: LeftDoubt}}, LeftDoubt},
		{[]ChildEnd{{Status: RunDone, Left: LeftSome}, {Status: RunDone, Left: LeftDoubt}}, LeftPart},
	} {
		if g := GroupOf(c.ends, false); g.Left != c.want || g.NothingLeft != (c.want == "") {
			t.Errorf("%+v: left %q, nothing left %v, want %q", c.ends, g.Left, g.NothingLeft, c.want)
		}
	}
	st := &RunState{}
	st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "r", RunFailed, 1, "i", 1
	for left, want := range map[LeftState]string{"": " (it may have been given back)", LeftStands: "", LeftPart: " (a part of it may have been given back)",
		LeftSome: " (nobody knows whether all of it was done)", LeftUnknown: " (nobody knows whether all of it was done)"} {
		st.Calls = map[string]*Stored{"pay#0": {Record: does("pay#0", "kid", kind(KindCall), func(r *Record) { r.Left = left })}}
		if msg := refused(st).Msg; !strings.HasSuffix(msg, "; not given back: pay#0"+want) {
			t.Errorf("the child told %q, and the error is %q, want it to end with %q", left, msg, want)
		}
	}
}
