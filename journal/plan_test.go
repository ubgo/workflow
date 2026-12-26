package journal

import (
	"errors"
	"fmt"
	"strings"
	"testing"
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
func equal(r *Record)                 { r.ID, r.InputFP = "pay", "sha256:same" }

func view(recs ...Record) View {
	return View{Run: "r", Status: RunFailed, Instance: "i", Generation: 1, Attempt: 1, Records: recs, Declines: map[string]int{"i/b~h0#0": 1}}
}

// The preview: what stays, what runs again under which key, and what an
// operator must know before saying yes.
func TestPlanReset(t *testing.T) {
	v := view(rec(1, "a#0", StatusDone, keyed), rec(2, "b#0", StatusFailed, definite, keyed), rec(3, "c#0", StatusDone), rec(4, "d#0", StatusDone, kind(KindRun)), rec(5, "e#0", StatusDone, kind(KindRun), readOnly),
		rec(6, "w#0", StatusDone, kind(KindWait), func(r *Record) { r.Action, r.Took = "ok T", "~in/ok#0" }), Record{Key: "~in/ok#0", ID: "ok", Kind: KindSignal, Seq: 7}, rec(8, "f#0", StatusRetry, keyed))
	v.Past = []Stretch{{Generation: 1, Attempt: 1, Records: []Record{rec(1, "lost#0", StatusFailed), rec(2, "b#0", StatusFailed)}}}
	p, err := PlanReset(v, ResetRequest{From: "b#0"})
	if err != nil {
		t.Fatal(err)
	}
	got := fmt.Sprintf("%s->%s attempt %d keeps %v raises %v unknown %v", p.Requested, p.From, p.Attempt, p.Kept, p.Raises, p.Unknown)
	if want := "b#0->b#0 attempt 2 keeps [a#0] raises [i/b~h0#0] unknown [lost#0]"; got != want {
		t.Fatalf("%s\nwant %s", got, want)
	}
	for i, want := range []string{
		"b#0 i/b~h0#0~d2 after [] nokey false unknown false signal ",
		"c#0 i/c~h0#0 after [b#0] nokey true unknown false signal ",
		"d#0 i/d~a2 after [b#0 c#0] nokey true unknown false signal ",
		"e#0 i/e~a2 after [b#0 c#0 d#0] nokey false unknown false signal ",
		"w#0  after [b#0 c#0 d#0 e#0] nokey false unknown false signal ~in/ok#0",
		"f#0 i/f~h0#0 after [b#0 c#0 d#0 e#0 w#0] nokey false unknown true signal ",
	} {
		c := p.Again[i]
		if got := fmt.Sprintf("%s %s after %v nokey %v unknown %v signal %s", c.Key, c.NewKey, c.DependsOn, c.NoKey, c.Unknown, c.Signal); got != want {
			t.Errorf("%s\nwant %s", got, want)
		}
	}
}

func TestPlanCompensated(t *testing.T) {
	base := []Record{rec(1, "x#0", StatusDone), rec(2, "a#0", StatusDone), rec(3, "b#0", StatusDone), rec(4, "c#0", StatusFailed)}
	for name, c := range map[string]struct {
		undo []Record
		req  ResetRequest
		from string // "" when refused
		n    int    // counts raised
	}{
		"nothing undone":                  {nil, ResetRequest{From: "c#0"}, "c#0", 0},
		"both undone":                     {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0")), rec(6, "ua#0", StatusDone, undoes("a#0"))}, ResetRequest{From: "c#0"}, "a#0", 2},
		"one undone":                      {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"))}, ResetRequest{From: "c#0"}, "b#0", 1},
		"kept on purpose":                 {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"))}, ResetRequest{From: "c#0", KeepCompensated: true}, "c#0", 0},
		"undone or not, nobody knows":     {[]Record{rec(5, "ub#0", StatusFailed, undoes("b#0"))}, ResetRequest{From: "c#0"}, "", 0},
		"one done, one unknown":           {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0")), rec(6, "ua#0", StatusRunning, undoes("a#0"))}, ResetRequest{From: "c#0"}, "", 0},
		"the undo was refused":            {[]Record{rec(5, "ub#0", StatusFailed, undoes("b#0"), definite)}, ResetRequest{From: "c#0"}, "c#0", 1},
		"from the compensation":           {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0")), rec(6, "ua#0", StatusFailed, undoes("a#0"))}, ResetRequest{From: "ua#0"}, "ua#0", 0},
		"from the effect itself":          {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"))}, ResetRequest{From: "b#0"}, "b#0", 1},
		"NextKey does not count it twice": {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"))}, ResetRequest{From: "b#0", NextKey: []string{"b#0"}}, "b#0", 1},
	} {
		p, err := PlanReset(view(append(append([]Record{}, base...), c.undo...)...), c.req)
		if c.from == "" {
			if !errors.Is(err, ErrMisuse) {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if err != nil || p.From != c.from || len(p.Raises) != c.n || (p.Why != "") != (p.From != c.req.From) {
			t.Errorf("%s: from %s raises %v why %q, %v; want %s and %d", name, p.From, p.Raises, p.Why, err, c.from, c.n)
		}
	}
	// A chain: undoing a call that was itself made after another undone one.
	p, err := PlanReset(view(rec(1, "a#0", StatusDone), rec(2, "b#0", StatusDone), rec(3, "ua#0", StatusDone, undoes("a#0")), rec(4, "c#0", StatusFailed), rec(5, "ub#0", StatusDone, undoes("b#0"))), ResetRequest{From: "c#0"})
	if err != nil || p.From != "a#0" {
		t.Errorf("a chain ends at %s: %v", p.From, err)
	}
}

func TestPlanEqualRequests(t *testing.T) {
	p, err := PlanReset(view(rec(1, "pay#0", StatusDone, equal), rec(2, "pay#1", StatusFailed, equal), rec(3, "x#0", StatusDone)), ResetRequest{From: FromStart})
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

func TestRegressUnknownBehindDone(t *testing.T) {
	v := view(rec(1, "charge#0", StatusDone), rec(2, "reserve#0", StatusDone), rec(3, "courier#0", StatusFailed),
		rec(4, "release#0", StatusFailed, undoes("reserve#0")), rec(5, "refund#0", StatusDone, undoes("charge#0")))
	p, err := PlanReset(v, ResetRequest{From: "courier#0"})
	if !errors.Is(err, ErrMisuse) {
		t.Fatalf("nobody knows whether release#0 undid reserve#0, and the reset goes ahead from %s, raising only %v", p.From, p.Raises)
	}
}

// TestLeavingRaisesOnce: an effect undone by two calls gets one new key.
func TestLeavingRaisesOnce(t *testing.T) {
	st := &RunState{Calls: map[string]*Stored{}}
	for _, r := range []Record{rec(1, "a#0", StatusDone), rec(2, "u#0", StatusDone, undoes("a#0")), rec(3, "u#1", StatusDone, undoes("a#0"))} {
		st.Calls[r.Key] = &Stored{Record: r}
	}
	if got := st.leaving(); len(got) != 1 {
		t.Fatal(got)
	}
}

// TestNextKeyOfAHalfStartedSpawn: a process that died while it started the
// children again linked only some; the others are found in the attempt before.
func TestNextKeyOfAHalfStartedSpawn(t *testing.T) {
	spawn, other := rec(1, "s#0", StatusRunning), rec(2, "s#1", StatusDone)
	spawn.Kind, other.Kind = KindSpawn, KindSpawn
	v := view(spawn, other)
	v.Children = []ChildLink{{Record: "s#0", Identity: "one"}, {Record: "s#1", Identity: "moved"}}
	v.Past = []Stretch{
		{Instance: v.Instance, Children: []ChildLink{{Record: "s#0", Identity: "one"}, {Record: "s#0", Identity: "two"}, {Record: "s#0", Identity: "moved"}, {Record: "x#0", Identity: "x"}}},
		{Instance: "i_other", Children: []ChildLink{{Record: "s#0", Identity: "older"}}},
	}
	raises := func() string {
		p, err := PlanReset(v, ResetRequest{From: "s#0", NextKey: []string{"s#0"}})
		if err != nil {
			t.Fatal(err)
		}
		return strings.Join(p.Raises, " ")
	}
	if got := raises(); got != "one two" {
		t.Fatal(got)
	}
	v.Records[0].Status = StatusDone // it started all it has
	if got := raises(); got != "one" {
		t.Fatal(got)
	}
}
