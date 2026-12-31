package journal

import (
	"errors"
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
	p, err := PlanReset(view(sel, signal(4, "reject", 100), signal(5, "approve", 200)), ResetRequest{From: "answer#0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Again[0].Signal; got != "~in/reject#0" {
		t.Errorf("the plan says the Select takes %q; the run takes ~in/reject#0, the oldest", got)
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
	if len(p.Notes) != 1 || !strings.Contains(p.Notes[0], "NextKey gives charge#0 of attempt 1 a new key") {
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
