package journal

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// request sets the key a call was sent under, for a call made with another input.
func request(key string) func(*Record) {
	return func(r *Record) { r.Request, r.InputFP = key, "sha256:"+key }
}

// A Select takes the oldest kept signal of any of its cases, so the plan
// has to name that one and not the one of the first case.
func TestPlanNamesTheSignalASelectTakes(t *testing.T) {
	sel := rec(3, "answer#0", StatusFailed, kind(KindSelect), func(r *Record) { r.Action = "approve T | reject T" })
	signal := func(seq int64, name string, at int64) Record {
		return Record{Key: "~in/" + name + "#0", ID: name, Kind: KindSignal, Seq: seq, At: time.Unix(at, 0)}
	}
	for _, later := range []int64{200, 50} { // the time of the later one may be the earlier
		p, err := PlanReset(view(sel, signal(4, "reject", 100), signal(5, "approve", later)), ResetRequest{From: "answer#0"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := p.Again[0].Signal; got != "~in/reject#0" {
			t.Errorf("with the times 100 and %d the plan says the Select takes %q; the run takes ~in/reject#0, the one kept first", later, got)
		}
	}
}

// One kept signal is taken once.
func TestPlanGivesASignalToOneWait(t *testing.T) {
	wait := func(seq int64, key string) Record {
		return rec(seq, key, StatusFailed, kind(KindWait), func(r *Record) { r.Action = "ok T" })
	}
	v := view(wait(1, "first#0"), wait(2, "second#0"), Record{Key: "~in/ok#0", ID: "ok", Kind: KindSignal, Seq: 3})
	p, err := PlanReset(v, ResetRequest{From: "first#0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p.Again[0].Signal != "~in/ok#0" || p.Again[1].Signal != "" {
		t.Errorf("first#0 takes %q and second#0 %q; there is one signal", p.Again[0].Signal, p.Again[1].Signal)
	}
}

// The plan has to list a call of an older attempt whose outcome nobody
// knows also when a later attempt made another request at the same place.
func TestPlanUnknownOfAnotherInput(t *testing.T) {
	v := view(rec(1, "charge#0", StatusDone, keyed, request("i/charge~hB#0"), attempt(2)), rec(2, "ship#0", StatusFailed, keyed, attempt(2)))
	v.Attempt, v.Past = 2, []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Called: true,
		Records: []Record{rec(3, "charge#0", StatusFailed, keyed, request("i/charge~hA#0"))}}}
	p, err := PlanReset(v, ResetRequest{From: "ship#0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(p.Unknown, "charge#0 of attempt 1") {
		t.Errorf("attempt 1 may have charged with another input, and the plan lists %v", p.Unknown)
	}
}

// Who asks the provider about that call sees a refund, when the flow made one that may have been
// for it. So the list says so.
func TestPlanUnknownNamesARefundInDoubt(t *testing.T) {
	v := view(rec(1, "charge#0", StatusFailed, keyed, definite, request("i/charge~hB#0"), attempt(2)),
		rec(2, "refund#0", StatusFailed, keyed, undoes("charge#0"), attempt(2)),
		rec(3, "ship#0", StatusFailed, keyed, attempt(2)))
	v.Attempt, v.Past = 2, []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Called: true,
		Records: []Record{rec(4, "charge#0", StatusFailed, keyed, request("i/charge~hA#0"))}}}
	p, err := PlanReset(v, ResetRequest{From: "ship#0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "charge#0 of attempt 1" + DoubtRefund.aside(); !slices.Contains(p.Unknown, want) {
		t.Errorf("the plan lists %q, want %q in it", p.Unknown, want)
	}
}

// The plan has to leave out one that a later attempt settled.
func TestPlanUnknownThatWasSettled(t *testing.T) {
	v := view(rec(1, "a#0", StatusFailed, keyed, attempt(3)))
	v.Attempt, v.Past = 3, []Stretch{
		{Instance: "i", Generation: 1, Attempt: 1, Called: true, Records: []Record{rec(2, "charge#0", StatusFailed, keyed)}},
		{Instance: "i", Generation: 1, Attempt: 2, Called: true, Records: []Record{rec(3, "charge#0", StatusDone, keyed, attempt(2))}}}
	p, err := PlanReset(v, ResetRequest{From: "a#0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Unknown) != 0 {
		t.Errorf("attempt 2 made charge#0 under the same key and it is done; the plan lists %v", p.Unknown)
	}
}

// NextKey has to reach a Do that only an earlier attempt made, as it
// reaches a Call and a Spawn: the run will send that key again.
func TestNextKeyOfAnEarlierAttemptsDo(t *testing.T) {
	charge := rec(3, "charge#0", StatusDone, keyed)
	v := view(rec(1, "a#0", StatusFailed, keyed, attempt(2)))
	v.Attempt, v.Past = 2, []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Called: true, Records: []Record{charge}}}
	p, err := PlanReset(v, ResetRequest{From: "a#0", NextKey: []string{"charge#0"}}, nil)
	if err != nil {
		t.Fatalf("the charge was given back at the provider, and there is no way to give it a new key: %v", err)
	}
	if !slices.Contains(p.Raises, charge.Request) {
		t.Errorf("it raises %v, want %s", p.Raises, charge.Request)
	}
	if len(p.Notes) != 1 || !strings.Contains(p.Notes[0], "NextKey gives charge#0 of attempt 1 a new key") || !strings.Contains(p.Notes[0], "makes a second one") {
		t.Errorf("the plan does not say which attempt made the call: %q", p.Notes)
	}
}

// What NextKey may not do is the same for a call of an earlier attempt: no new
// key for a compensation, nor for a request that a call which stays made.
func TestNextKeyOfAnEarlierAttemptIsRefused(t *testing.T) {
	past := func(r Record) View {
		v := view(rec(1, "a#0", StatusDone, keyed, attempt(2), request("i/charge~hB#0")), rec(2, "b#0", StatusFailed, keyed, attempt(2)))
		v.Attempt, v.Past = 2, []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Called: true, Records: []Record{r}}}
		return v
	}
	for name, c := range map[string]struct {
		was  Record
		is   error
		part string
	}{
		"a compensation":             {rec(3, "x#0", StatusDone, keyed, undoes("a#0")), ErrMisuse, "would give it back a second time"},
		"the request of a kept call": {rec(3, "x#0", StatusFailed, keyed, request("i/charge~hB#0")), ErrMisuse, "names a request that a#0 made too"},
		"a Run":                      {rec(3, "x#0", StatusFailed, kind(KindRun)), ErrMisuse, "only a Do, a Call or a Spawn keeps its key"},
		"a call nobody made":         {rec(3, "y#0", StatusFailed, keyed), ErrNotFound, "no attempt of the run has made"},
	} {
		_, err := PlanReset(past(c.was), ResetRequest{From: "b#0", NextKey: []string{"x#0"}}, nil)
		if !errors.Is(err, c.is) || !strings.Contains(err.Error(), c.part) {
			t.Errorf("%s: %v; want %q", name, err, c.part)
		}
	}
}

// The ways on from a refusal keep what the refused reset asked for.
func TestWaysKeepDropSignals(t *testing.T) {
	v := view(rec(1, "a#0", StatusDone, keyed), rec(2, "ua#0", StatusDone, keyed, undoes("a#0")), rec(3, "b#0", StatusFailed, keyed))
	_, err := PlanReset(v, ResetRequest{From: "a#0", DropSignals: true}, nil)
	var f *ForwardError
	if !errors.As(err, &f) {
		t.Fatal(err)
	}
	i := slices.IndexFunc(f.Ways, func(w Way) bool { return w.Reset != nil })
	if i < 0 || f.Ways[i].Reset.From != "b#0" || !f.Ways[i].Reset.DropSignals {
		t.Errorf("the ways are %+v", f.Ways)
	}
}

// older is an attempt of the runs that view makes.
func older(n int, recs ...Record) Stretch {
	return Stretch{Instance: "i", Generation: 1, Attempt: n, Called: true, Records: recs}
}

// A call was done under a key, and a later attempt was refused under it: the provider
// had forgotten the key. A new key could do it a second time, so the reset keeps the
// key and the plan says why. NextKey still gives a new one.
func TestARefusalAfterTheWorkWasDoneKeepsTheKey(t *testing.T) {
	const id = "i/charge~h0#0"
	refused := rec(3, "charge#0", StatusFailed, keyed, definite, attempt(3))
	given := rec(2, "refund#0", StatusDone, keyed, undoes("charge#0"))
	for name, c := range map[string]struct {
		past   []Stretch
		req    ResetRequest
		newKey string
		says   bool
	}{
		"done before":                   {[]Stretch{older(1, rec(1, "charge#0", StatusDone, keyed)), older(2)}, ResetRequest{}, id, true},
		"done before, with NextKey":     {[]Stretch{older(1, rec(1, "charge#0", StatusDone, keyed))}, ResetRequest{NextKey: []string{"charge#0"}}, id + "~d1", false},
		"never done":                    {[]Stretch{older(1, rec(1, "charge#0", StatusFailed, keyed))}, ResetRequest{}, id + "~d1", false},
		"done under another key":        {[]Stretch{{Instance: "i", Generation: 1, Attempt: 1, Called: true, Declines: map[string]int{id: 4}, Records: []Record{rec(1, "charge#0", StatusDone, keyed)}}}, ResetRequest{}, id + "~d1", false},
		"done in another generation":    {[]Stretch{{Instance: "j", Generation: 1, Attempt: 1, Called: true, Records: []Record{rec(1, "charge#0", StatusDone, keyed)}}}, ResetRequest{}, id + "~d1", false},
		"done before and given back":    {[]Stretch{older(1, rec(1, "charge#0", StatusDone, keyed), given)}, ResetRequest{}, id + "~d1", false},
		"done before, with no such key": {[]Stretch{older(1, rec(1, "charge#0", StatusDone))}, ResetRequest{}, id + "~d1", false},
	} {
		t.Run(name, func(t *testing.T) {
			v := view(refused)
			v.Attempt, v.Past = 3, c.past
			p, err := newPlanner(v, ResetRequest{From: "charge#0", NextKey: c.req.NextKey}, nil)
			if err != nil {
				t.Fatal(err)
			}
			got := p.plannedCalls()[0]
			if got.NewKey != c.newKey {
				t.Errorf("the key is %s, want %s", got.NewKey, c.newKey)
			}
			if changes := c.newKey != id; got.RaisesKey != changes {
				t.Errorf("another key than before: %v, want %v", got.RaisesKey, changes)
			}
			if says := len(p.held) == 1; says != c.says {
				t.Errorf("a line about the key: %v, want %v", says, c.says)
			}
		})
	}
	v := view(refused)
	v.Attempt, v.Past = 3, []Stretch{older(1, rec(1, "charge#0", StatusDone, keyed)), older(2)}
	p, err := PlanReset(v, ResetRequest{From: "charge#0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if notes := strings.Join(p.Notes, "\n"); !strings.Contains(notes, "charge#0 was done in attempt 1 and refused in attempt 3") || len(p.Raises) != 0 {
		t.Errorf("the plan raises %v and says %q", p.Raises, notes)
	}
}

// The body of a plain job that was done with its key, and then refused under it.
func TestARefusedBodyKeepsTheKeyItWorkedUnder(t *testing.T) {
	for name, c := range map[string]struct {
		keyed  bool
		raises int
	}{"it read its key": {true, 0}, "it never read its key": {false, 1}} {
		v := View{Run: "r", Status: RunFailed, Instance: "i", Generation: 1, Attempt: 2, BodyKey: "i/~body", BodyEnd: BodyNo, BodyKeyed: true,
			Past: []Stretch{{Instance: "i", Generation: 1, Attempt: 1, BodyKey: "i/~body", BodyEnd: BodyDone, BodyKeyed: c.keyed}}}
		p, err := PlanReset(v, ResetRequest{From: FromBody}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if said := strings.Contains(strings.Join(p.Notes, "\n"), "the body was done in attempt 1"); len(p.Raises) != c.raises || said != (c.raises == 0) {
			t.Errorf("%s: raises %v, notes %q", name, p.Raises, p.Notes)
		}
	}
}

// What an older attempt did stands beside what the current one shows: the plan names it
// and says whether the reset makes it a second time.
func TestAPlanNamesWhatAnOlderAttemptDid(t *testing.T) {
	did := func(more ...func(*Record)) Record { return rec(1, "charge#0", StatusDone, more...) }
	const stands = "charge#0 of attempt 1 is done and stands"
	for name, c := range map[string]struct {
		now  Record
		was  Record
		next []string
		says string
	}{
		"no key, then a no":             {rec(2, "charge#0", StatusFailed, definite, attempt(2)), did(), nil, "it had no key"},
		"no key, then unknown":          {rec(2, "charge#0", StatusFailed, attempt(2)), did(), nil, "it had no key"},
		"no key, done again":            {rec(2, "charge#0", StatusDone, attempt(2)), did(), nil, ""},
		"one key, unknown, a new key":   {rec(2, "charge#0", StatusFailed, keyed, attempt(2)), did(keyed), []string{"charge#0"}, "under another key"},
		"one key, unknown":              {rec(2, "charge#0", StatusFailed, keyed, attempt(2)), did(keyed), nil, ""},
		"one key, a no":                 {rec(2, "charge#0", StatusFailed, keyed, definite, attempt(2)), did(keyed), nil, ""}, // the held key tells it
		"one key, a no, and a new key":  {rec(2, "charge#0", StatusFailed, keyed, definite, attempt(2)), did(keyed), []string{"charge#0"}, "under another key"},
		"another input":                 {rec(2, "charge#0", StatusDone, keyed, attempt(2), request("i/charge~hB#0")), did(keyed), nil, "it sends the same key"},
		"not made in the newer attempt": {rec(2, "a#0", StatusFailed, keyed, attempt(2)), did(keyed), nil, "it sends the same key"},
	} {
		v := view(c.now)
		v.Attempt, v.Past = 2, []Stretch{older(1, c.was)}
		p, err := PlanReset(v, ResetRequest{From: c.now.Key, NextKey: c.next}, nil)
		if err != nil {
			t.Fatal(name, err)
		}
		if notes := strings.Join(p.Notes, "\n"); strings.Contains(notes, stands) != (c.says != "") || !strings.Contains(notes, c.says) {
			t.Errorf("%s: notes %q, want one with %q", name, p.Notes, c.says)
		}
	}
}

// The charge that NextKey replaces stands, or may, whichever attempt made it: the plan says so
// once, and warns of a refund that finds both charges by one reference.
func TestNextKeyWarnsOfAReferenceThatBothHave(t *testing.T) {
	const done, maybe, none = "the call is done already", "nobody knows whether the call is done", ""
	charge := func(n int, status Status, more ...func(*Record)) Record {
		return rec(int64(n), "charge#0", status, append([]func(*Record){keyed, attempt(n)}, more...)...)
	}
	use := func(u KeyUse) func(*Record) { return func(r *Record) { r.KeyUse = u } }
	other := rec(2, "a#0", StatusFailed, keyed, attempt(2))
	for name, c := range map[string]struct {
		was, now Record
		want     string
	}{
		"done, then a no":               {charge(1, StatusDone), charge(2, StatusFailed, definite), done},
		"no answer, then a no":          {charge(1, StatusFailed, use(KeyOpen)), charge(2, StatusFailed, definite, use(KeyUnread)), maybe},
		"no answer, and not made again": {charge(1, StatusFailed), other, maybe},
		"done, and not made again":      {charge(1, StatusDone), other, done},
		"a no, then no answer":          {charge(1, StatusFailed, definite), charge(2, StatusFailed), maybe},
		"a no, and then done":           {charge(1, StatusFailed, definite), charge(2, StatusDone), done},
		"a no, twice":                   {charge(1, StatusFailed, definite), charge(2, StatusFailed, definite), none},
	} {
		v := view(c.now)
		v.Attempt, v.Past = 2, []Stretch{older(1, c.was)}
		p, err := PlanReset(v, ResetRequest{From: c.now.Key, NextKey: []string{"charge#0"}}, nil)
		if err != nil {
			t.Fatal(name, err)
		}
		notes, times := strings.Join(p.Notes, "\n"), 1
		if c.want == none {
			times = 0
		}
		if strings.Count(notes, bothHaveIt) != times || !strings.Contains(notes, c.want) {
			t.Errorf("%s: notes %q, want the warning %d times, with %q", name, p.Notes, times, c.want)
		}
	}
}

// Attempt 1 charged and got no answer, and attempt 2 asked again under the same key, heard that it
// is done, and gave it back. Nothing of it stands, so NextKey makes no second one. An undo that
// began may have given it back: the warning says that too.
func TestNextKeyWarnsOfNoChargeThatIsBack(t *testing.T) {
	was, again := rec(1, "charge#0", StatusFailed, keyed), rec(2, "charge#0", StatusDone, keyed, attempt(2))
	for name, c := range map[string]struct {
		change func(v *View)
		want   string
	}{
		"it stands": {func(*View) {}, ", and the call is done already, so that makes a second one"},
		"it is back": {func(v *View) {
			v.Records = append(v.Records, rec(3, "refund#0", StatusDone, keyed, attempt(2), undoes("charge#0")))
		}, ""},
		"an undo began": {func(v *View) {
			v.Undone = &UndoMark{Calls: []UndoneCall{{Identity: again.Request, Key: again.Request}}}
		}, ", and the call is done already (an undo of that began: undo.Plan says what came of it), so that makes a second one"},
	} {
		v := view(again)
		v.Attempt, v.Past = 2, []Stretch{older(1, was)}
		c.change(&v)
		p := &planner{view: v.withUndone(), calls: v.calls()}
		got := p.secondOne("charge#0", again)
		if c.want == "" && got != "" || c.want != "" && got != c.want+bothHaveIt {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}

// NextKey gave a call of attempt 1 a new child. What the first child did stands, and the
// notes on the children that start again look into the new one only: so the plan has a line
// about the child left behind, also for one item of a Spawn, and for a call of a child.
func TestAPlanNamesAChildThatWasReplaced(t *testing.T) {
	const left = " of attempt 1 left child r_old behind (charge#0 stands): "
	const goesOn = "with the input it had there it goes on with that child"
	const again = "made again it starts a new child, which does that a second time"
	old := View{Run: "r_old", Key: "i/part~hA#0", Status: RunFailed, Generation: 1, Attempt: 1, Records: []Record{does("charge#0", "o/charge", keyed)}}
	now := View{Run: "r_new", Key: "i/part~hA#0~d1", Status: RunFailed, Generation: 1, Attempt: 1}
	other := View{Run: "r_b", Key: "i/part/bbbbbb#0", Status: RunDone, Generation: 1, Attempt: 1}
	paid := func(k Kind, identity string, kids func(RunID) []ChildLink) View {
		call := func(seq int64, status Status, more ...func(*Record)) Record {
			return rec(seq, "part#0", status, append([]func(*Record){kind(k), func(r *Record) {
				if k == KindCall {
					r.Request = identity
				}
			}}, more...)...)
		}
		v := view(call(2, StatusFailed, attempt(2)))
		v.Attempt, v.Children, v.Declines = 2, kids("r_new"), map[string]int{identity: 1}
		was := older(1, call(1, StatusFailed))
		was.Children = kids("r_old")
		v.Past = []Stretch{was}
		return v
	}
	byCall := paid(KindCall, "i/part~hA#0", func(run RunID) []ChildLink {
		return []ChildLink{{Run: run, Record: "part#0", Identity: "i/part~hA#0"}}
	})
	bySpawn := paid(KindSpawn, "i/part/aaaaaa#0", func(run RunID) []ChildLink {
		return []ChildLink{{Run: run, Record: "part#0", Identity: "i/part/aaaaaa#0"}, {Run: "r_b", Record: "part#0", Identity: "i/part/bbbbbb#0"}}
	})
	below := byCall
	below.Run, below.Key = "r_mid", ""
	above := view(rec(1, "mid#0", StatusFailed, kind(KindCall), request("i/mid~hA#0")))
	above.Children = []ChildLink{{Run: "r_mid", Record: "mid#0", Identity: "i/mid~hA#0"}}
	changed := byCall // not by NextKey: attempt 2 made the call with another input
	changed.Declines, changed.Records = nil, []Record{rec(2, "part#0", StatusFailed, kind(KindCall), request("i/part~hB#0"), attempt(2))}
	changed.Children = []ChildLink{{Run: "r_changed", Record: "part#0", Identity: "i/part~hB#0"}}
	fewer := bySpawn
	fewer.Declines, fewer.Children = nil, []ChildLink{{Run: "r_b", Record: "part#0", Identity: "i/part/bbbbbb#0"}}
	belowFewer := fewer
	belowFewer.Run, belowFewer.Key = "r_few", ""
	aboveFewer := above
	aboveFewer.Children = []ChildLink{{Run: "r_few", Record: "mid#0", Identity: "i/mid~hA#0"}}
	same := byCall
	same.Declines, same.Children = nil, byCall.Past[0].Children
	for name, c := range map[string]struct {
		v    View
		from string
		want string // "": no note
	}{
		"a call":                             {byCall, "part#0", "part#0" + left + again},
		"an item":                            {bySpawn, "part#0", "part#0/aaaa#0" + left + again},
		"a call of a child":                  {above, "mid#0", "child mid#0: part#0" + left + again},
		"with another input":                 {changed, "part#0", "part#0" + left + goesOn},
		"the same child":                     {same, "part#0", ""},
		"a call that is kept":                {byCall, "next#0", "part#0" + left + "this reset does not make that call again"},
		"an item that the newest list lacks": {fewer, "part#0", "part#0/aaaa#0" + left + goesOn},
		"such an item in a child":            {aboveFewer, "mid#0", "child mid#0: part#0/aaaa#0" + left + goesOn},
	} {
		if c.from == "next#0" {
			c.v.Records = append(slices.Clone(c.v.Records), rec(3, "next#0", StatusFailed, keyed, attempt(2)))
		}
		kids := map[RunID]View{"r_old": old, "r_new": now, "r_b": other, "r_mid": below, "r_few": belowFewer, "r_changed": {Run: "r_changed", Status: RunFailed}}
		if strings.Contains(name, "item") {
			first, next := old, now
			first.Key, next.Key = "i/part/aaaaaa#0", "i/part/aaaaaa#0~d1"
			kids["r_old"], kids["r_new"] = first, next
		}
		p, err := PlanReset(c.v, ResetRequest{From: c.from}, reader(kids))
		if err != nil {
			t.Fatal(name, err)
		}
		n := 0
		for _, note := range p.Notes {
			if strings.Contains(note, "left child") {
				n++
			}
		}
		if c.want == "" && n > 0 || c.want != "" && (n != 1 || !strings.Contains(strings.Join(p.Notes, "\n"), c.want)) {
			t.Errorf("%s: notes %q, want one with %q", name, p.Notes, c.want)
		}
	}
}

// Attempt 1 started a child after a call whose answer it may depend on, and attempt 2
// stopped at that call. With another answer the child is another one, beside what the first
// did: the plan says so, for the run itself and for a child.
func TestAPlanNamesACallThatOnlyAnOlderAttemptCameTo(t *testing.T) {
	for _, k := range []Kind{KindCall, KindSpawn} {
		identity := "i/part~hA#0"
		if k == KindSpawn {
			identity = "i/part/aaaaaa#0"
		}
		v := view(rec(3, "stock#0", StatusFailed, kind(KindRun), readOnly, attempt(2)))
		v.Attempt = 2
		part := rec(2, "part#0", StatusFailed, kind(k), func(r *Record) {
			if k == KindCall {
				r.Request = identity
			}
		})
		was := older(1, rec(1, "stock#0", StatusDone, kind(KindRun), readOnly), part)
		was.Children = []ChildLink{{Run: "r_kid", Record: "part#0", Identity: identity}}
		v.Past = []Stretch{was}
		kid := View{Run: "r_kid", Key: identity, Status: RunFailed, Generation: 1, Attempt: 1, Records: []Record{does("charge#0", "o/charge", keyed)}}
		mid := v
		mid.Run = "r_mid"
		above := view(rec(1, "mid#0", StatusFailed, kind(KindCall), request("i/mid~hA#0")))
		above.Children = []ChildLink{{Run: "r_mid", Record: "mid#0", Identity: "i/mid~hA#0"}}
		for want, of := range map[string]View{
			"(child r_kid): charge#0 stands":                                        v,
			"child mid#0: a call before part#0 runs again and may answer otherwise": above,
		} {
			if k == KindCall && of.Run == v.Run && of.Attempt == 2 {
				want = "part#0: if it is made with another input this time, child r_kid stays as it is: charge#0 stands"
			}
			p, err := PlanReset(of, ResetRequest{From: FromStart}, reader(map[RunID]View{"r_kid": kid, "r_mid": mid}))
			if err != nil || !strings.Contains(strings.Join(p.Notes, "\n"), want) {
				t.Errorf("%s: %q, %v; want %q", k, p.Notes, err, want)
			}
		}
	}
}

// Attempt 1 charged, attempt 2 asked again under the same key and got no answer, and
// attempt 3 did not get that far. The charge stands, so the plan tells it, once and by
// the attempt that asked last.
func TestAPlanNamesAChargeThatALaterAttemptAskedForAgain(t *testing.T) {
	for want, next := range map[string][]string{
		"charge#0 of attempt 2 is done and stands: with the input it had it sends the same key, and with another it is made beside this one": nil,
		"NextKey gives charge#0 of attempt 1 a new key": {"charge#0"}, // where it was made first
	} {
		v := view(rec(3, "a#0", StatusFailed, keyed, attempt(3)))
		v.Attempt, v.Past = 3, []Stretch{older(1, rec(1, "charge#0", StatusDone, keyed)), older(2, rec(2, "charge#0", StatusFailed, keyed, attempt(2)))}
		p, err := PlanReset(v, ResetRequest{From: "a#0", NextKey: next}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Notes) != 1 || !strings.Contains(p.Notes[0], want) || len(p.Unknown) != 0 {
			t.Errorf("NextKey %v: notes %q, unknown %v; want one note with %q", next, p.Notes, p.Unknown, want)
		}
	}
}

// NextKey of a charge that the newest attempt never came to: the note names the attempt
// that did it, not one that got a no, and a charge under an older key has its own line.
func TestNextKeyNamesTheAttemptThatDidIt(t *testing.T) {
	for name, c := range map[string]struct {
		first Record
		want  []string
	}{
		"a no, then done": {rec(1, "charge#0", StatusFailed, keyed, definite), []string{"NextKey gives charge#0 of attempt 2 a new key"}},
		"done under two keys": {rec(1, "charge#0", StatusDone, keyed), []string{"NextKey gives charge#0 of attempt 2 a new key",
			"charge#0 of attempt 1 is done and stands: made again, it goes out under another key"}},
	} {
		v := view(rec(3, "a#0", StatusFailed, keyed, attempt(3)))
		again := older(2, rec(2, "charge#0", StatusDone, keyed, attempt(2)))
		again.Declines = map[string]int{c.first.Request: 1}
		v.Attempt, v.Declines, v.Past = 3, again.Declines, []Stretch{older(1, c.first), again}
		p, err := PlanReset(v, ResetRequest{From: "a#0", NextKey: []string{"charge#0"}}, nil)
		if err != nil {
			t.Fatal(name, err)
		}
		for _, want := range c.want {
			if len(p.Notes) != len(c.want) || strings.Count(strings.Join(p.Notes, "\n"), want) != 1 {
				t.Errorf("%s: notes %q, want %q", name, p.Notes, c.want)
			}
		}
	}
}

// Attempt 1 made charge#1, and attempt 2 asked for the same at another place, charge#0, and
// got no answer. NextKey names charge#0, which the newest attempt made, so no note on an
// earlier call tells that the charge is known done.
func TestNextKeyOfAChargeThatMovedNamesTheDoneOne(t *testing.T) {
	same := request("i/charge~hB#0")
	v := view(rec(3, "charge#0", StatusFailed, keyed, same, attempt(2)))
	v.Attempt, v.Past = 2, []Stretch{older(1, rec(1, "charge#0", StatusDone, keyed), rec(2, "charge#1", StatusDone, keyed, same))}
	p, err := PlanReset(v, ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := "charge#1 of attempt 1 is done and stands: made again, it goes out under another key"
	if strings.Count(strings.Join(p.Notes, "\n"), want) != 1 {
		t.Errorf("notes %q, want once %q", p.Notes, want)
	}
}

// A charge that is known done is told so, also when the newest try under its key got no
// answer, or was sent under another key.
func TestAReplacedChildsKnownChargeIsToldAsDone(t *testing.T) {
	lost := func(r *Record) { r.Status, r.Definite, r.Attempt = StatusFailed, false, 2 }
	for name, declines := range map[string]map[string]int{"one key": nil, "two keys": {"kid/card": 1}} {
		kid := View{Run: "kid", Status: RunFailed, Attempt: 2, Generation: 1, Declines: declines, Records: []Record{does("card#0", "kid/card", keyed, lost)},
			Past: []Stretch{{Attempt: 1, Generation: 1, Called: true, Records: []Record{does("card#0", "kid/card", keyed)}}}}
		p, read := paidBy(kid, 0)
		plan, err := PlanReset(p, ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}, read)
		if err != nil || !strings.Contains(strings.Join(plan.Notes, "\n"), "card#0 of it is done") {
			t.Errorf("%s: %q, %v", name, plan.Notes, err)
		}
		left, err := whatStands(read, ChildLink{Run: "kid"}, compensationClaim{})
		if err != nil || !strings.Contains(left, "card#0") || strings.Contains(left, "card#0 may stand") && declines == nil {
			t.Errorf("%s: it leaves %q, %v", name, left, err)
		}
	}
}

// A no of a body that never read its key: the key was asked for nothing in that
// attempt, so it stays, and what an older attempt sent under it stays unknown.
func TestANoBeforeTheKeyRaisesNothing(t *testing.T) {
	for keyed, want := range map[bool]string{false: "raises [] unknown [the body of attempt 1]", true: "raises [i/~body] unknown []"} {
		v := View{Run: "r", Status: RunFailed, Instance: "i", Generation: 1, Attempt: 2, BodyKey: "i/~body", BodyEnd: BodyNo, BodyKeyed: keyed,
			Past: []Stretch{{Instance: "i", Generation: 1, Attempt: 1, BodyKey: "i/~body", BodyEnd: BodyUnknown, BodyKeyed: true}}}
		p, err := PlanReset(v, ResetRequest{From: FromBody}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprintf("raises %v unknown %v", p.Raises, p.Unknown); got != want {
			t.Errorf("read its key %v: %s, want %s", keyed, got, want)
		}
		// In a run that gives something back no new key is sent for what may be done.
		v.Parent = &Parent{Run: "p", Undoing: true}
		_, err = v.newKeys(v.callsByKey(), ResetRequest{NextKey: []string{FromBody}}, true)
		if errors.Is(err, ErrMisuse) == keyed {
			t.Errorf("read its key %v: NextKey in a refund answers %v", keyed, err)
		}
	}
}

// The no of a try that never read the key of its Do speaks for no older try that sent
// it, so the key stays, in the attempt that sent it and in a later one. A no is no try
// that may have acted, so another one after it moves the key on.
func TestANoOfADoBeforeItsKeyRaisesNothing(t *testing.T) {
	use := func(u KeyUse) func(*Record) { return func(r *Record) { r.KeyUse = u } }
	no := []func(*Record){keyed, definite, attempt(2)}
	for name, c := range map[string]struct {
		older []func(*Record)
		last  KeyUse
		want  string
	}{
		"sent, then a no without the key": {[]func(*Record){keyed, use(KeyOpen)}, KeyUnread, "raises [] unknown [charge#0 of attempt 1]"},
		"sent, then a no under it":        {[]func(*Record){keyed, use(KeyOpen)}, "", "raises [i/charge~h0#0] unknown []"},
		"a no, and another no":            {[]func(*Record){keyed, definite, use(KeyUnread)}, KeyUnread, "raises [i/charge~h0#0] unknown []"},
		"open in the last attempt":        {[]func(*Record){keyed, definite, use(KeyUnread)}, KeyOpen, "raises [] unknown []"},
	} {
		v := view(rec(2, "charge#0", StatusFailed, append(no, use(c.last))...))
		v.Attempt, v.Past = 2, []Stretch{older(1, rec(1, "charge#0", StatusFailed, c.older...))}
		p, err := PlanReset(v, ResetRequest{From: "charge#0"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprintf("raises %v unknown %v", p.Raises, p.Unknown); got != c.want {
			t.Errorf("%s: %s, want %s", name, got, c.want)
		}
		if again := p.Again[0]; again.Unknown != (c.last == KeyOpen) { // Unknown of the plan is for older attempts
			t.Errorf("%s: the call of this attempt is unknown %v", name, again.Unknown)
		}
		if said := strings.Contains(strings.Join(p.Notes, "\n"), "got no answer in attempt 1, and the no of attempt 2 came before the action read its key"); said != (name == "sent, then a no without the key") {
			t.Errorf("%s: the plan says %q", name, p.Notes)
		}
	}
	cut := rec(1, "charge#0", StatusRunning, keyed) // a try whose worker died may have read it
	if !cut.IsKeyOpen() || !cut.Unknown() || rec(1, "look#0", StatusRunning, keyed, func(r *Record) { r.ReadOnly = true }).IsKeyOpen() {
		t.Error("a try that was cut off is one that may have sent its key, but for a call that only reads")
	}
}

// Of the older tries under one key, one that is known to have done the work speaks for it,
// also when a newer one got no answer: nobody has to ask the provider then.
func TestAPlanNamesTheTryThatIsKnownToHaveDoneIt(t *testing.T) {
	use := func(u KeyUse) func(*Record) { return func(r *Record) { r.KeyUse = u } }
	v := view(rec(3, "charge#0", StatusFailed, keyed, definite, attempt(3), use(KeyUnread)))
	v.Attempt = 3
	v.Past = []Stretch{older(1, rec(1, "charge#0", StatusDone, keyed)), older(2, rec(2, "charge#0", StatusFailed, keyed, attempt(2), use(KeyOpen)))}
	p, err := PlanReset(v, ResetRequest{From: "charge#0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	said := strings.Join(p.Notes, "\n")
	if !strings.Contains(said, "was done in attempt 1, and the no of attempt 3 came before the action read its key") || strings.Contains(said, "got no answer in attempt 2") {
		t.Errorf("the plan says %q", p.Notes)
	}
}

// What a child did in an older attempt stands beside a later no that does not speak for
// it: one under another key, one with no key at all, or one of a provider that had
// forgotten the key. A reset that may give the call another input says that it stays.
func TestAPlanSaysWhatAChildLeavesBehindAfterANo(t *testing.T) {
	for name, c := range map[string]struct {
		change   []func(*Record)
		declines map[string]int
	}{
		"under another key": {[]func(*Record){keyed}, map[string]int{"i/pay~h0#0": 1}},
		"without a key":     {nil, nil},
		"under one key":     {[]func(*Record){keyed}, nil},
	} {
		kid := View{Run: "kid", Key: "id", Status: RunFailed, Instance: "i", Generation: 1, Attempt: 2, Declines: c.declines,
			Records: []Record{rec(2, "pay#0", StatusFailed, append(c.change, definite, attempt(2))...)}, Past: []Stretch{older(1, rec(1, "pay#0", StatusDone, c.change...))}}
		top := view(rec(1, "price#0", StatusDone, keyed), rec(2, "k#0", StatusFailed, func(r *Record) { r.Kind, r.Request = KindCall, "id" }))
		top.Children = []ChildLink{{Run: "kid", Record: "k#0", Identity: "id"}}
		p, err := PlanReset(top, ResetRequest{From: "price#0"}, func(RunID) (View, error) { return kid, nil })
		if err != nil {
			t.Fatal(err)
		}
		notes := strings.Join(p.Notes, "\n")
		if !strings.Contains(notes, "k#0: if it is made with another input this time, child kid stays as it is: pay#0 stands") {
			t.Errorf("%s: attempt 1 of the child paid, and the plan does not say that this stays: %q", name, notes)
		}
		if said := strings.Contains(notes, "child k#0: pay#0 was done in attempt 1 and refused in attempt 2"); said != (name == "under one key") {
			t.Errorf("%s: the plan says of the child's key: %q", name, notes)
		}
	}
}

// A try under the old key is not settled by one under a new key.
func TestPlanUnknownUnderTheOldKey(t *testing.T) {
	v := view(rec(2, "charge#0", StatusDone, keyed, attempt(2)), rec(3, "ship#0", StatusFailed, keyed, attempt(2)))
	v.Declines = map[string]int{"i/charge~h0#0": 1}
	v.Attempt, v.Past = 2, []Stretch{older(1, rec(1, "charge#0", StatusFailed, keyed))}
	p, err := PlanReset(v, ResetRequest{From: "ship#0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(p.Unknown, []string{"charge#0 of attempt 1"}) {
		t.Errorf("nobody knows what charge#0 of attempt 1 did under its own key; the plan lists %q", p.Unknown)
	}
}

// A run that started again from its first generation and stopped there has a later one
// only in its history. What stands of that one is in the plan too, whether its parent
// starts the run again or the run itself is reset.
func TestAPlanNamesWhatALaterGenerationDid(t *testing.T) {
	stretch := func(instance string, generation, n int, continued bool, recs ...Record) Stretch {
		return Stretch{Instance: instance, Generation: generation, Attempt: n, Called: true, Continued: continued, Records: recs}
	}
	part := func(instance string, n int, status Status, change ...func(*Record)) Record {
		return rec(1, "part#0", status, append(change, request(instance+"/part~h0#0"), attempt(n))...)
	}
	for name, c := range map[string]struct {
		second   []Record // of generation 2 in attempt 1, and then in attempt 2
		later    []Record
		of       string // the instance of generation 2 in attempt 2
		declines map[string]int
		child    string // what the plan of the parent says of it, "" for nothing
		own      string // the same of a reset of the run itself
	}{
		"refused later under one key": {
			second: []Record{part("j", 1, StatusDone, keyed)}, later: []Record{part("j", 2, StatusFailed, keyed, definite)}, of: "j",
			child: "part#0 of generation 2 was done in attempt 1 and refused in attempt 2 under one key",
			own:   "g2/part#0 of attempt 1 is done and stands: with the input it had it sends the same key",
		},
		"never reached again": {
			second: []Record{part("j", 1, StatusDone, keyed)}, later: nil, of: "j",
			child: "g2/part#0 of attempt 1 is done and stands: with the input it had it sends the same key",
			own:   "g2/part#0 of attempt 1 is done and stands: with the input it had it sends the same key",
		},
		"another input later": {
			second: []Record{part("j", 1, StatusDone, keyed)}, later: []Record{part("other", 2, StatusFailed, keyed, definite)}, of: "other",
			child: "a call before g2/part#0 runs again and may answer otherwise: with another input that is another request, made beside what stands",
			own:   "g2/part#0 of attempt 1 is done and stands: with the input it had it sends the same key, and with another it is made beside this one",
		},
		"nobody knows": {
			second: []Record{part("j", 1, StatusFailed, keyed)}, later: nil, of: "j",
			child: "g2/part#0 of attempt 1 may have happened",
			own:   "g2/part#0 of attempt 1 may have happened",
		},
		"without a key": {
			second: []Record{part("j", 1, StatusDone)}, later: nil, of: "j",
			child: "g2/part#0 of attempt 1 is done and stands: it had no key, so made again it happens a second time",
			own:   "g2/part#0 of attempt 1 is done and stands: it had no key, so made again it happens a second time",
		},
		"its key moved on": {
			second: []Record{part("j", 1, StatusDone, keyed)}, later: nil, of: "j", declines: map[string]int{"j/part~h0#0": 1},
			child: "g2/part#0 of attempt 1 is done and stands: made again, it goes out under another key and happens a second time",
			own:   "g2/part#0 of attempt 1 is done and stands: made again, it goes out under another key and happens a second time",
		},
		"it only read": {
			second: []Record{part("j", 1, StatusDone, keyed, readOnly)}, later: nil, of: "j",
		},
	} {
		run := View{Run: "kid", Key: "id", Status: RunFailed, Instance: "i", Generation: 1, Attempt: 3, Declines: c.declines,
			Records: []Record{rec(9, "look#0", StatusFailed, readOnly, attempt(3))},
			Past: []Stretch{stretch("i", 1, 1, false), stretch("j", 2, 1, false, c.second...),
				stretch("i", 1, 2, false), stretch(c.of, 2, 2, false, c.later...)}}
		top := view(rec(1, "price#0", StatusDone, keyed), rec(2, "k#0", StatusFailed, func(r *Record) { r.Kind, r.Request = KindCall, "id" }))
		top.Children = []ChildLink{{Run: "kid", Record: "k#0", Identity: "id"}}
		of, err := PlanReset(top, ResetRequest{From: "k#0"}, func(RunID) (View, error) { return run, nil })
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		own, err := PlanReset(run, ResetRequest{From: FromStart}, nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for who, x := range map[string]struct {
			notes []string
			want  string
		}{"the parent": {of.Notes, c.child}, "the run": {own.Notes, c.own}} {
			notes := strings.Join(x.notes, "\n")
			if said := strings.Contains(notes, "part#0"); x.want == "" && said || !strings.Contains(notes, x.want) {
				t.Errorf("%s: the plan of %s says %q, want %q", name, who, notes, x.want)
			}
		}
	}
}

// The same for what an older attempt of a child did in the generation it is in: the
// newest attempt never came to that call.
func TestAPlanNamesWhatAnOlderAttemptOfAChildDid(t *testing.T) {
	for name, c := range map[string]struct {
		past Stretch
		want string
	}{
		"a call with a key":    {older(1, rec(1, "pay#0", StatusDone, keyed)), "pay#0 of attempt 1 is done and stands: with the input it had it sends the same key"},
		"a call without one":   {older(1, rec(1, "mail#0", StatusDone)), "mail#0 of attempt 1 is done and stands: it had no key"},
		"a body without a key": {Stretch{Instance: "i", Generation: 1, Attempt: 1, BodyKey: "i/~body", BodyEnd: BodyDone}, "the body of attempt 1 is done and stands: it had no key"},
	} {
		kid := View{Run: "kid", Key: "id", Status: RunFailed, Instance: "i", Generation: 1, Attempt: 2,
			Records: []Record{rec(2, "look#0", StatusFailed, readOnly, attempt(2))}, Past: []Stretch{c.past}}
		top := view(rec(1, "k#0", StatusFailed, func(r *Record) { r.Kind, r.Request = KindCall, "id" }))
		top.Children = []ChildLink{{Run: "kid", Record: "k#0", Identity: "id"}}
		p, err := PlanReset(top, ResetRequest{From: "k#0"}, func(RunID) (View, error) { return kid, nil })
		if err != nil {
			t.Fatal(err)
		}
		if notes := strings.Join(p.Notes, "\n"); strings.Count(notes, "child k#0: "+c.want) != 1 {
			t.Errorf("%s: the plan says %q, want once %q", name, notes, c.want)
		}
	}
}

// Without a key each try is an effect of its own: that nobody knows what the newest did
// does not tell of an older one that is done.
func TestAPlanNamesADoneTryBeforeOneThatNobodyKnows(t *testing.T) {
	kid := View{Run: "kid", Key: "id", Status: RunFailed, Instance: "i", Generation: 1, Attempt: 2,
		Records: []Record{rec(2, "mail#0", StatusFailed, attempt(2))}, Past: []Stretch{older(1, rec(1, "mail#0", StatusDone))}}
	top := view(rec(1, "k#0", StatusFailed, func(r *Record) { r.Kind, r.Request = KindCall, "id" }))
	top.Children = []ChildLink{{Run: "kid", Record: "k#0", Identity: "id"}}
	for name, c := range map[string]struct {
		next []string
		want []string
	}{
		"the child starts again": {nil, []string{"k#0: mail#0 may have happened", "k#0: mail#0 of attempt 1 is done and stands: it had no key"}},
		"a new child":            {[]string{"k#0"}, []string{"nobody knows whether mail#0 of it happened", "becomes a new one: mail#0 of it is done"}},
	} {
		p, err := PlanReset(top, ResetRequest{From: "k#0", NextKey: c.next}, func(RunID) (View, error) { return kid, nil })
		if err != nil {
			t.Fatal(name, err)
		}
		for _, want := range c.want {
			if strings.Count(strings.Join(p.Notes, "\n"), want) != 1 {
				t.Errorf("%s: the plan says %q, want once %q", name, p.Notes, want)
			}
		}
	}
}

// Of a generation that was pruned the plan says that something of it stands, when
// something does.
func TestAPlanNamesAPrunedGenerationOfAChild(t *testing.T) {
	for _, stood := range []bool{true, false} {
		kid := View{Run: "kid", Key: "id", Status: RunFailed, Instance: "j", Generation: 2, Attempt: 1,
			Records: []Record{rec(2, "look#0", StatusFailed, readOnly)},
			Past:    []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Continued: true, Pruned: &PrunedStretch{Stood: stood, Children: 1}}}}
		top := view(rec(1, "k#0", StatusFailed, func(r *Record) { r.Kind, r.Request = KindCall, "id" }))
		top.Children = []ChildLink{{Run: "kid", Record: "k#0", Identity: "id"}}
		p, err := PlanReset(top, ResetRequest{From: "k#0"}, func(RunID) (View, error) { return kid, nil })
		if err != nil {
			t.Fatal(err)
		}
		if notes := strings.Join(p.Notes, "\n"); strings.Contains(notes, "child k#0: generation 1 of attempt 1 was pruned, and something it did stands or may") != stood ||
			strings.Contains(notes, "A child it called may be pruned too: such a call fails") != stood {
			t.Errorf("something stood %v, and the plan says %q", stood, notes)
		}
	}
}
