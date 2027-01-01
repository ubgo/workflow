package journal

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func rec(seq int64, key string, status Status, more ...func(*Record)) Record {
	r := Record{Key: key, ID: key[:len(key)-2], Kind: KindDo, Status: status, Definite: status == StatusDone, Attempt: 1, Seq: seq, Request: "i/" + key[:len(key)-2] + "~h0#0", InputFP: "sha256:" + key}
	for _, f := range more {
		f(&r)
	}
	return r
}

func undoes(key string) func(*Record) { return func(r *Record) { r.Compensates = key } }
func kind(k Kind) func(*Record)       { return func(r *Record) { r.Kind, r.Request = k, "" } }
func definite(r *Record)              { r.Definite = true }
func readOnly(r *Record)              { r.ReadOnly = true }
func keyed(r *Record)                 { r.Keyed = true }
func noEffect(r *Record)              { r.NoEffect = true }
func equal(r *Record)                 { r.ID, r.InputFP = "pay", "sha256:same" }

func view(recs ...Record) View {
	return View{Run: "r", Status: RunFailed, Instance: "i", Generation: 1, Attempt: 1, Records: recs, Declines: map[string]int{"i/b~h0#0": 1}}
}

// The preview: what stays, what runs again under which key, and what an
// operator must know before saying yes.
func TestPlanReset(t *testing.T) {
	v := view(rec(1, "a#0", StatusDone, keyed), rec(2, "b#0", StatusFailed, definite, keyed), rec(3, "c#0", StatusDone), rec(4, "d#0", StatusDone, kind(KindRun)), rec(5, "e#0", StatusDone, kind(KindRun), readOnly),
		rec(6, "w#0", StatusDone, kind(KindWait), func(r *Record) { r.Action, r.Took = "ok T", "~in/ok#0" }), Record{Key: "~in/ok#0", ID: "ok", Kind: KindSignal, Seq: 7}, rec(8, "f#0", StatusRetry, keyed), rec(9, "h#0", StatusDone, noEffect))
	v.Attempt = 2
	// Nobody knows what b#0 of attempt 1 did: it had no key, so the refusal of
	// attempt 2 says nothing about it.
	v.Past = []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Records: []Record{rec(1, "lost#0", StatusFailed), rec(2, "b#0", StatusFailed)}}}
	p, err := PlanReset(v, ResetRequest{From: "b#0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := fmt.Sprintf("%s attempt %d keeps %v raises %v unknown %v", p.From, p.Attempt, p.Kept, p.Raises, p.Unknown)
	if want := "b#0 attempt 3 keeps [a#0] raises [i/b~h0#0] unknown [lost#0 of attempt 1 b#0 of attempt 1]"; got != want {
		t.Fatalf("%s\nwant %s", got, want)
	}
	for i, want := range []string{
		"b#0 i/b~h0#0~d2 (another) after [] nokey false unknown false signal ",
		"c#0 i/c~h0#0 after [b#0] nokey true unknown false signal ",
		"d#0 i/d~a3 after [b#0 c#0] nokey true unknown false signal ",
		"e#0 i/e~a3 after [b#0 c#0 d#0] nokey false unknown false signal ",
		"w#0  after [b#0 c#0 d#0 e#0] nokey false unknown false signal ~in/ok#0",
		"f#0 i/f~h0#0 after [b#0 c#0 d#0 e#0 w#0] nokey false unknown true signal ",
		"h#0 i/h~h0#0 after [b#0 c#0 d#0 e#0 w#0 f#0] nokey false unknown false signal ",
	} {
		c := p.Again[i]
		key := c.NewKey
		if c.RaisesKey {
			key += " (another)"
		}
		if got := fmt.Sprintf("%s %s after %v nokey %v unknown %v signal %s", c.Key, key, c.DependsOn, c.NoKey, c.Unknown, c.Signal); got != want {
			t.Errorf("%s\nwant %s", got, want)
		}
	}
}

func TestPlanEqualRequests(t *testing.T) {
	p, err := PlanReset(view(rec(1, "pay#0", StatusDone, equal), rec(2, "pay#1", StatusFailed, equal), rec(3, "x#0", StatusDone)), ResetRequest{From: FromStart}, nil)
	if err != nil || fmt.Sprint(p.Again[0].EqualTo, p.Again[1].EqualTo, p.Again[2].EqualTo) != "[pay#1] [pay#0] []" {
		t.Fatalf("%+v %v", p.Again, err)
	}
}

func TestGroupAndDeclines(t *testing.T) {
	g := GroupOf([]ChildEnd{{Index: 2, Status: RunCancelled}, {Index: 0, Status: RunDone, Out: []byte("1")}, {Index: 1, Status: RunFailed}}, false)
	if fmt.Sprint(g.Succeeded, g.Failed, g.Cancelled, g.Children[0].Index, g.Children[2].Index) != "1 1 1 0 2" || g.Children[0].Out == nil {
		t.Fatalf("%+v", g)
	}
	if GroupOf([]ChildEnd{{Status: RunDone, Out: []byte("1")}}, true).Children[0].Out != nil {
		t.Fatal("CountsOnly kept an output")
	}
	for _, c := range []struct{ pin, target, from, want int }{{1, 2, 0, 1}, {1, 2, 1, 2}, {1, 3, 2, 1}, {2, 1, 1, 2}, {2, 2, 1, 2}} {
		if got := NextPin(c.pin, c.target, c.from); got != c.want {
			t.Errorf("NextPin(%d, %d, %d) = %d, want %d", c.pin, c.target, c.from, got, c.want)
		}
	}
}

// TestNextKeyOfAHalfStartedSpawn: a process that died while it started the
// children again linked only some; the others are found in the attempt before.
func TestNextKeyOfAHalfStartedSpawn(t *testing.T) {
	spawn, other := rec(1, "s#0", StatusRunning), rec(2, "s#1", StatusDone)
	spawn.Kind, other.Kind = KindSpawn, KindSpawn
	child := func(call, name string) ChildLink {
		return ChildLink{Run: RunID("r-" + name), Record: call, Identity: name}
	}
	v := view(spawn, other)
	v.Children = []ChildLink{child("s#0", "one"), child("s#1", "moved")}
	v.Past = []Stretch{
		{Instance: v.Instance, Children: []ChildLink{child("s#0", "one"), child("s#0", "two"), child("s#0", "moved"), child("x#0", "x")}},
		{Instance: "i_other", Children: []ChildLink{child("s#0", "older")}},
	}
	raises := func() string {
		p, err := PlanReset(v, ResetRequest{From: "s#0", NextKey: []string{"s#0"}}, gone)
		if err != nil {
			t.Fatal(err)
		}
		return strings.Join(p.Raises, " ")
	}
	if got := raises(); got != "one two" {
		t.Fatal(got)
	}
	v.Records[0].Status = StatusDone       // it started all it has
	if got := raises(); got != "one two" { // and an item an earlier attempt started is still the call's
		t.Fatal(got)
	}
}

func gone(RunID) (View, error) { return View{}, ErrNotFound }

// TestSaidNo: a failed child did nothing only when every request of it got a no,
// in every attempt and generation.
func TestSaidNo(t *testing.T) {
	keyed := func(r *Record) { r.Keyed = true }
	no := rec(1, "u#0", StatusFailed, definite, keyed)
	unknown, did := rec(1, "u#0", StatusFailed, keyed), rec(1, "u#0", StatusDone, keyed)
	for name, c := range map[string]struct {
		now, past []Record
		change    func(*RunState)
		want      bool
	}{
		"a no":                                  {now: []Record{no}, want: true},
		"nobody knows":                          {now: []Record{unknown}},
		"unknown, then a no":                    {now: []Record{no}, past: []Record{unknown}, want: true},
		"unknown without a key, then a no":      {now: []Record{no}, past: []Record{rec(1, "u#0", StatusFailed)}},
		"unknown, then a no under a new key":    {now: []Record{no}, past: []Record{unknown}, change: func(st *RunState) { st.Declines = map[string]int{no.Request: 1} }},
		"done, then a no":                       {now: []Record{no}, past: []Record{did}},
		"a no beside something done":            {now: []Record{no, rec(2, "v#0", StatusDone)}},
		"a no beside something read":            {now: []Record{no, rec(2, "v#0", StatusDone, readOnly)}, want: true},
		"a no beside something with no effect":  {now: []Record{no, rec(2, "v#0", StatusDone, noEffect)}, want: true},
		"unknown in a Run, then a no in one":    {now: []Record{rec(1, "u#0", StatusFailed, kind(KindRun), definite)}, past: []Record{rec(1, "u#0", StatusFailed, kind(KindRun))}},
		"a job's no":                            {change: func(st *RunState) { st.BodyDefinite = true }, want: true},
		"a job that failed":                     {},
		"never begun":                           {change: func(st *RunState) { st.BodyStarted = time.Time{} }, want: true},
		"a job's no after a generation's work":  {past: []Record{did}, change: func(st *RunState) { st.BodyDefinite = true }},
		"a job's no after an attempt that did":  {change: func(st *RunState) { st.BodyDefinite, st.Past = true, []*PastState{{BodyEnd: BodyDone}} }},
		"a job's no after one that did not end": {change: func(st *RunState) { st.BodyDefinite, st.Attempts = true, []AttemptEnd{{Status: RunFailed}} }, want: true},
		"cancelled":                             {now: []Record{no}, change: func(st *RunState) { st.Status = RunCancelled }},
	} {
		st := &RunState{
			StateStanding: StateStanding{Status: RunFailed, Anchor: "u#0"},
			StateBody:     StateBody{BodyStarted: time.Unix(1, 0)},
			StateRecords:  StateRecords{Calls: map[string]*Stored{}},
		}
		for _, r := range c.now {
			st.Calls[r.Key] = &Stored{Record: r}
		}
		if len(c.past) > 0 {
			st.Past = []*PastState{{}}
			for _, r := range c.past {
				st.Past[0].Records = append(st.Past[0].Records, &Stored{Record: r})
			}
		}
		if c.change != nil {
			c.change(st)
		}
		if got := st.isDefiniteNo(len(st.view().Stands()) == 0); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}

// A plan with no way to read other runs is made for a run that never had any,
// and refused, before anything is worked out, for one with a child in whichever
// attempt or with a run above it.
func TestPlanResetWithNoReader(t *testing.T) {
	link := []ChildLink{{Run: "kid", Record: "call#0", Identity: "c"}}
	call := rec(1, "call#0", StatusDone, kind(KindCall))
	for name, change := range map[string]func(*View){
		"a child of an older attempt": func(v *View) {
			v.Attempt, v.Past = 2, []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Records: []Record{call}, Children: link}}
		},
		"a child of an older generation": func(v *View) {
			v.Generation, v.Past = 2, []Stretch{{Instance: "old", Generation: 1, Attempt: 1, Continued: true, Records: []Record{call}, Children: link}}
		},
		"a child now":    func(v *View) { v.Children, v.Records = link, append(v.Records, call) },
		"a run above it": func(v *View) { v.Parent = &Parent{Run: "top"} },
		"no other run":   nil,
	} {
		v := view(rec(2, "a#0", StatusFailed))
		if change != nil {
			change(&v)
		}
		p, err := PlanReset(v, ResetRequest{From: "a#0"}, nil)
		if change == nil && err != nil || change != nil && (!errors.Is(err, ErrMisuse) || !strings.Contains(err.Error(), "needs a way to read") || p.From != "") {
			t.Errorf("%s: %+v, %v", name, p, err)
		}
	}
}
