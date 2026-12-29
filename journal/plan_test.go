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
func unkeyed(r *Record)               { r.InputFP = "unkeyed" } // for TestPlanKeptRunInChild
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
	v.Past = []Stretch{{Generation: 1, Attempt: 1, Records: []Record{rec(1, "lost#0", StatusFailed), rec(2, "b#0", StatusFailed)}}}
	p, err := PlanReset(v, ResetRequest{From: "b#0"}, nil)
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
		"h#0 i/h~h0#0 after [b#0 c#0 d#0 e#0 w#0 f#0] nokey false unknown false signal ",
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
		n    int    // counts raised: an effect that was undone, and what undid it
	}{
		"nothing undone":                  {nil, ResetRequest{From: "c#0"}, "c#0", 0},
		"both undone":                     {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0")), rec(6, "ua#0", StatusDone, undoes("a#0"))}, ResetRequest{From: "c#0"}, "a#0", 4},
		"one undone":                      {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"))}, ResetRequest{From: "c#0"}, "b#0", 2},
		"kept on purpose":                 {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"))}, ResetRequest{From: "c#0", KeepCompensated: []string{"b#0"}}, "c#0", 1}, // the refund that is done is raised: the next one is another request (design question 36)
		"undone or not, nobody knows":     {[]Record{rec(5, "ub#0", StatusFailed, undoes("b#0"))}, ResetRequest{From: "c#0"}, "", 0},
		"one done, one unknown":           {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0")), rec(6, "ua#0", StatusRunning, undoes("a#0"))}, ResetRequest{From: "c#0"}, "", 0},
		"the undo was refused":            {[]Record{rec(5, "ub#0", StatusFailed, undoes("b#0"), definite)}, ResetRequest{From: "c#0"}, "c#0", 1},
		"from the compensation":           {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0")), rec(6, "ua#0", StatusFailed, undoes("a#0"))}, ResetRequest{From: "ua#0"}, "ua#0", 0},
		"named, and another undone":       {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0")), rec(6, "ua#0", StatusDone, undoes("a#0"))}, ResetRequest{From: "c#0", KeepCompensated: []string{"b#0"}}, "a#0", 3},
		"unknown, and named":              {[]Record{rec(5, "ub#0", StatusFailed, undoes("b#0"))}, ResetRequest{From: "c#0", KeepCompensated: []string{"b#0"}}, "c#0", 0},
		"moves, and nobody knows":         {[]Record{rec(5, "ub#0", StatusFailed, undoes("b#0"))}, ResetRequest{From: "b#0"}, "", 0},
		"moves, and it was undone":        {[]Record{rec(5, "ub#0", StatusFailed, undoes("b#0"))}, ResetRequest{From: "b#0", NextKey: []string{"b#0"}}, "b#0", 2},
		"moves, and it was not":           {[]Record{rec(5, "ub#0", StatusFailed, undoes("b#0"))}, ResetRequest{From: FromStart, KeepCompensated: []string{"b#0"}}, FromStart, 0},
		"moves, undone, and settled":      {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"))}, ResetRequest{From: FromStart, KeepCompensated: []string{"b#0"}}, FromStart, 1},
		"settles nothing":                 {nil, ResetRequest{From: "c#0", KeepCompensated: []string{"b#0"}}, "", 0},
		"settles no name":                 {nil, ResetRequest{From: "c#0", KeepCompensated: []string{}}, "", 0},
		"undone in two parts":             {[]Record{rec(5, "u1#0", StatusDone, undoes("b#0")), rec(6, "u2#0", StatusFailed, undoes("b#0"))}, ResetRequest{From: "c#0"}, "", 0},
		"undone and not":                  {[]Record{rec(5, "ub#0", StatusFailed, undoes("b#0"))}, ResetRequest{From: "b#0", NextKey: []string{"b#0"}, KeepCompensated: []string{"b#0"}}, "", 0},
		"from the effect itself":          {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"))}, ResetRequest{From: "b#0"}, "b#0", 2},
		"NextKey does not count it twice": {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"))}, ResetRequest{From: "b#0", NextKey: []string{"b#0"}}, "b#0", 2},
	} {
		p, err := PlanReset(view(append(append([]Record{}, base...), c.undo...)...), c.req, nil)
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
	p, err := PlanReset(view(rec(1, "a#0", StatusDone), rec(2, "b#0", StatusDone), rec(3, "ua#0", StatusDone, undoes("a#0")), rec(4, "c#0", StatusFailed), rec(5, "ub#0", StatusDone, undoes("b#0"))), ResetRequest{From: "c#0"}, nil)
	if err != nil || p.From != "a#0" {
		t.Errorf("a chain ends at %s: %v", p.From, err)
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

func TestRegressUnknownBehindDone(t *testing.T) {
	v := view(rec(1, "charge#0", StatusDone), rec(2, "reserve#0", StatusDone), rec(3, "courier#0", StatusFailed),
		rec(4, "release#0", StatusFailed, undoes("reserve#0")), rec(5, "refund#0", StatusDone, undoes("charge#0")))
	p, err := PlanReset(v, ResetRequest{From: "courier#0"}, nil)
	if !errors.Is(err, ErrMisuse) {
		t.Fatalf("nobody knows whether release#0 undid reserve#0, and the reset goes ahead from %s, raising only %v", p.From, p.Raises)
	}
}

// TestLeavingRaisesOnce: an effect undone by two calls of one request gets one
// new key, and that request one.
func TestLeavingRaisesOnce(t *testing.T) {
	st := &RunState{Calls: map[string]*Stored{}}
	for _, r := range []Record{rec(1, "a#0", StatusDone), rec(2, "u#0", StatusDone, undoes("a#0")), rec(3, "u#1", StatusDone, undoes("a#0"))} {
		st.Calls[r.Key] = &Stored{Record: r}
	}
	if got := st.leaving(); fmt.Sprint(got) != "[i/a~h0#0 i/u~h0#0]" {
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

func marked(m ...Compensation) func(*Record) { return func(r *Record) { r.Compensation = m } }

// TestMarks: what an effect's record says after its compensations moved, for
// every order of outcomes.
func TestMarks(t *testing.T) {
	was := func(o Undone) Compensation {
		return Compensation{By: "u#0", Request: "i/u~h0#0", Attempt: 1, Outcome: o}
	}
	for name, c := range map[string]struct {
		mark []Compensation
		undo []Record
		want string
	}{
		"done":                     {nil, []Record{rec(5, "u#0", StatusDone, undoes("a#0"))}, "[{u#0 i/u~h0#0 2 done}]"},
		"unknown":                  {nil, []Record{rec(5, "u#0", StatusRetry, undoes("a#0"))}, "[{u#0 i/u~h0#0 2 unknown}]"},
		"a definite no":            {nil, []Record{rec(5, "u#0", StatusFailed, undoes("a#0"), definite)}, "[]"},
		"a Run is its own request": {nil, []Record{rec(5, "u#0", StatusDone, undoes("a#0"), kind(KindRun))}, "[{u#0 u#0~a1 2 done}]"},
		"unknown, then done":       {[]Compensation{was(UndoneUnknown)}, []Record{rec(5, "u#0", StatusDone, undoes("a#0"))}, "[{u#0 i/u~h0#0 2 done}]"},
		"unknown, then refused":    {[]Compensation{was(UndoneUnknown)}, []Record{rec(5, "u#0", StatusFailed, undoes("a#0"), definite)}, "[]"},
		"done, then refused":       {[]Compensation{was(UndoneDone)}, []Record{rec(5, "u#0", StatusFailed, undoes("a#0"), definite)}, "[{u#0 i/u~h0#0 1 done}]"},
		"done, then unknown":       {[]Compensation{was(UndoneDone)}, []Record{rec(5, "u#0", StatusFailed, undoes("a#0"))}, "[{u#0 i/u~h0#0 1 done}]"},
		"settled, then unknown":    {[]Compensation{was(UndoneSettled)}, []Record{rec(5, "u#0", StatusFailed, undoes("a#0"))}, "[{u#0 i/u~h0#0 2 unknown}]"},
		"settled, then done":       {[]Compensation{was(UndoneSettled)}, []Record{rec(5, "u#0", StatusDone, undoes("a#0"))}, "[{u#0 i/u~h0#0 2 done}]"},
		"two requests":             {[]Compensation{was(UndoneDone)}, []Record{rec(5, "v#0", StatusFailed, undoes("a#0"))}, "[{u#0 i/u~h0#0 1 done} {v#0 i/v~h0#0 2 unknown}]"},
		"another effect's":         {nil, []Record{rec(5, "u#0", StatusDone, undoes("b#0"))}, "[]"},
	} {
		if got := showMarks(rec(1, "a#0", StatusDone, marked(c.mark...)).marks(c.undo, 2)); strings.ReplaceAll(got, "{}", "") != c.want {
			t.Errorf("%s: %s, want %s", name, got, c.want)
		}
	}
}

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
		st := &RunState{Status: RunFailed, BodyStarted: time.Unix(1, 0), Anchor: "u#0", Calls: map[string]*Stored{}}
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
		if got := st.saidNo(len(st.view().Stands()) == 0); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}

// TestPlanMarks: a compensation an earlier reset sent to history counts as one
// among the current records does.
func TestPlanMarks(t *testing.T) {
	done := Compensation{By: "ua#0", Request: "i/ua~h0#0", Attempt: 1, Outcome: UndoneDone}
	unknown, settled := done, done
	unknown.Outcome, settled.Outcome = UndoneUnknown, UndoneSettled
	plan := func(mark Compensation, req ResetRequest) (ResetPlan, error) {
		v := view(rec(1, "a#0", StatusDone, marked(mark)), rec(2, "c#0", StatusFailed))
		v.Attempt = 2
		return PlanReset(v, req, nil)
	}
	p, err := plan(done, ResetRequest{From: "c#0"})
	if err != nil || p.From != "a#0" || fmt.Sprint(p.Raises) != "[i/a~h0#0 i/ua~h0#0]" || !strings.Contains(p.Why, "ua#0 of attempt 1 undid a#0") || fmt.Sprint(p.Again[0].CompensatedBy) != "[ua#0 (attempt 1, in history)]" {
		t.Errorf("done: %+v, %v", p, err)
	}
	_, err = plan(unknown, ResetRequest{From: "c#0"})
	if !errors.Is(err, ErrMisuse) || !strings.Contains(err.Error(), "ua#0 of attempt 1") || !strings.Contains(err.Error(), `NextKey("a#0")`) || !strings.Contains(err.Error(), "leave the run queued") || strings.Contains(err.Error(), "or reset from ua#0") {
		t.Errorf("unknown: %v", err)
	}
	if p, err = plan(settled, ResetRequest{From: "c#0"}); err != nil || p.From != "c#0" || p.marks != nil {
		t.Errorf("settled: %+v, %v", p, err)
	}
	if p, err = plan(unknown, ResetRequest{From: "c#0", KeepCompensated: []string{"a#0"}}); err != nil || len(p.marks) != 1 || showMarks(p.marks["a#0"]) != "[{ua#0 i/ua~h0#0 1 settled}]" {
		t.Errorf("kept: %+v, %v", p, err)
	}
}

// TestPlanRunEffect: a Run has a new key at every reset, so NextKey may name
// one only to say that it was undone; then what undid it gets a new key too.
func TestPlanRunEffect(t *testing.T) {
	for undo, ok := range map[Status]bool{StatusFailed: true, StatusDone: false} {
		p, err := PlanReset(view(rec(1, "a#0", StatusDone, kind(KindRun)), rec(2, "u#0", undo, undoes("a#0"))), ResetRequest{From: "a#0", NextKey: []string{"a#0"}}, nil)
		if ok != (err == nil) || ok && fmt.Sprint(p.Raises) != "[i/u~h0#0]" {
			t.Errorf("undone %s: %v, raises %v", undo, err, p.Raises)
		}
	}
}

// TestPlanKeepRun: a Run at or after the reset point has no key to keep, also
// where another effect moved the point back over it.
func TestPlanKeepRun(t *testing.T) {
	for _, undo := range []Status{StatusFailed, StatusDone} {
		run, void := rec(2, "hold#0", StatusDone, kind(KindRun)), rec(5, "void#0", undo, undoes("hold#0"))
		calls := []Record{rec(1, "a#0", StatusDone), run, rec(3, "x#0", StatusFailed), rec(4, "back#0", StatusDone, undoes("a#0")), void}
		plan := func(from string, keep ...string) error {
			_, err := PlanReset(view(calls...), ResetRequest{From: from, KeepCompensated: keep}, nil)
			return err
		}
		if err := plan("x#0", "a#0", "hold#0"); err != nil {
			t.Errorf("void %s, kept before the point: %v", undo, err)
		}
		if err := plan("hold#0", "a#0", "hold#0"); !errors.Is(err, ErrMisuse) || !strings.Contains(err.Error(), "KeepCompensated names hold#0, a Run") {
			t.Errorf("void %s, at the point: %v", undo, err)
		}
		if err := plan("x#0", "hold#0"); !errors.Is(err, ErrMisuse) || !strings.Contains(err.Error(), "KeepCompensated names hold#0, a Run") || !strings.Contains(err.Error(), "moved from x#0 to a#0") || strings.Contains(err.Error(), onlyLater) {
			t.Errorf("void %s, after the point moved: %v", undo, err)
		}
	}
}

// TestPlanMovesTo: one undone effect moves the point back over a compensation of
// another, which moves it on over the Run.
func TestPlanMovesTo(t *testing.T) {
	calls := []Record{rec(1, "a#0", StatusDone), rec(2, "hold#0", StatusDone, kind(KindRun)), rec(3, "b#0", StatusDone), rec(4, "ua#0", StatusDone, undoes("a#0")),
		rec(5, "x#0", StatusFailed), rec(6, "ub#0", StatusDone, undoes("b#0")), rec(7, "void#0", StatusFailed, undoes("hold#0"))}
	for keep, offered := range map[string]bool{"": false, "b#0": true} {
		req := ResetRequest{From: "x#0"}
		if keep != "" {
			req.KeepCompensated = []string{keep}
		}
		_, err := PlanReset(view(calls...), req, nil)
		if !errors.Is(err, ErrMisuse) || strings.Contains(err.Error(), `KeepCompensated("b#0", "hold#0")`) != offered || strings.Contains(err.Error(), "ua#0 undid a#0") == offered {
			t.Errorf("keeping %q: %v", keep, err)
		}
	}
}

// TestPlanRefuseFromACompensation: a reset from a compensating call moves
// nothing back, so its refusal does not say so.
func TestPlanRefuseFromACompensation(t *testing.T) {
	calls := []Record{rec(1, "a#0", StatusDone), rec(2, "ua#0", StatusDone, undoes("a#0")), rec(3, "hold#0", StatusDone, kind(KindRun)), rec(4, "void#0", StatusFailed, undoes("hold#0"))}
	_, err := PlanReset(view(calls...), ResetRequest{From: "ua#0"}, nil)
	if !errors.Is(err, ErrMisuse) || !strings.Contains(err.Error(), onlyLater) || strings.Contains(err.Error(), "moves back") {
		t.Error(err)
	}
}

// TestPlanNamesOfRuns: a Run nothing undid is refused as any other name is, and
// the names a refusal offers hold no Run that runs again.
func TestPlanNamesOfRuns(t *testing.T) {
	v := view(rec(1, "free#0", StatusDone, kind(KindRun)), rec(2, "hold#0", StatusDone, kind(KindRun)), rec(3, "a#0", StatusDone), rec(4, "ua#0", StatusDone, undoes("a#0")), rec(5, "void#0", StatusDone, undoes("hold#0")))
	for from, could := range map[string]string{"free#0": ": it can name a#0", "a#0": ""} {
		_, err := PlanReset(v, ResetRequest{From: from, KeepCompensated: []string{"free#0", "a#0"}}, nil)
		if !errors.Is(err, ErrMisuse) || !strings.Contains(err.Error(), `"free#0", which no compensation undid`) || !strings.HasSuffix(err.Error(), could) {
			t.Errorf("from %s: %v", from, err)
		}
	}
}

// TestPlanItems: one item of a Spawn is named by its hash, shortened or not.
func TestPlanItems(t *testing.T) {
	spawn := rec(1, "pay#0", StatusDone, kind(KindSpawn))
	v := view(spawn, rec(2, "x#0", StatusFailed))
	for i, id := range []string{"i/pay/spawn/9f3a11#0", "i/pay/spawn/9f3a22#0", "i/pay/spawn/9f3a22#1", "i/pay/spawn/77aa00#0"} {
		v.Children = append(v.Children, ChildLink{Run: RunID(fmt.Sprint("c", i)), Record: "pay#0", Identity: id})
	}
	read := func(id RunID) (View, error) {
		c := view(rec(1, "charge#0", StatusDone), rec(2, "fee#0", StatusDone), rec(3, "undo#0", StatusFailed, undoes("charge#0")))
		c.Run, c.Instance = id, string(id)
		if id != "c1" {
			c.Records = c.Records[:2]
		}
		return c, nil
	}
	for name, c := range map[string]struct {
		next, keep []string
		want       string // the raises, or a part of the refusal
	}{
		"nobody knows":              {nil, nil, `KeepCompensated("pay#0/9f3a2#0/charge#0")`},
		"another item":              {[]string{"pay#0/77aa#0"}, nil, `NextKey("pay#0/77aa#0", "pay#0/9f3a2#0")`},
		"the item is new":           {[]string{"pay#0/9f3a2#0"}, nil, "[i/pay/spawn/9f3a22#0]"},
		"every item is new":         {[]string{"pay#0"}, nil, "[i/pay/spawn/77aa00#0 i/pay/spawn/9f3a11#0 i/pay/spawn/9f3a22#0 i/pay/spawn/9f3a22#1]"},
		"two items fit":             {[]string{"pay#0/9f3a#0"}, nil, "fits 2 items"},
		"two items fit, kept":       {nil, []string{"pay#0/9f3a#0"}, "fits 2 items"},
		"no such item":              {[]string{"pay#0/beef#0"}, nil, "no child for that item"},
		"the effect stands":         {nil, []string{"pay#0/9f3a2#0/charge#0"}, "[]"},
		"the item answers nothing":  {nil, []string{"pay#0/9f3a22#0"}, `or with KeepCompensated("pay#0/9f3a2#0/charge#0")`},
		"nor does the Spawn":        {nil, []string{"pay#0"}, `or with KeepCompensated("pay#0/9f3a2#0/charge#0")`},
		"the item beside its name":  {nil, []string{"pay#0/9f3a2#0/charge#0", "pay#0/9f3a2#0"}, "names \"pay#0/9f3a2#0\", which no compensation"},
		"the Spawn beside the name": {nil, []string{"pay#0/9f3a2#0/charge#0", "pay#0"}, "names \"pay#0\", which no compensation"},
		"an effect nothing undid":   {nil, []string{"pay#0/9f3a2#0/charge#0", "pay#0/9f3a2#0/fee#0"}, "it can name pay#0/9f3a2#0/charge#0"},
		"an item nothing undid":     {nil, []string{"pay#0/9f3a2#0/charge#0", "pay#0/77aa#0"}, "names \"pay#0/77aa#0\""},
		"an item, and no effect":    {nil, []string{"pay#0/9f3a2#0/"}, "want a call, or a path"},
		"an item of something else": {[]string{"x#0/77aa#0"}, nil, "has not made"},
	} {
		p, err := PlanReset(v, ResetRequest{From: "pay#0", NextKey: c.next, KeepCompensated: c.keep}, read)
		got := fmt.Sprint(p.Raises)
		if err != nil {
			got = err.Error()
		}
		if !strings.Contains(got, c.want) || err != nil && strings.HasPrefix(c.want, "[") {
			t.Errorf("%s: %s, want %s", name, got, c.want)
		}
	}
	p, err := PlanReset(v, ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0/9f3a2#0/charge#0"}}, read)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(p.stands); got != "[{c1 1 charge#0}]" {
		t.Errorf("saved on: %s", got)
	}
	if _, err := PlanReset(v, ResetRequest{From: "x#0"}, nil); err != nil { // the children stay
		t.Errorf("after the children: %v", err)
	}
}

// TestPlanGenerations: a child starts again from its first generation, whose
// effects a compensation of that time may have undone.
func TestPlanGenerations(t *testing.T) {
	v := view(rec(1, "pay#0", StatusDone, kind(KindCall)))
	v.Children = []ChildLink{{Run: "c", Record: "pay#0", Identity: "i/pay~h0#0~call/kid"}}
	child := view()
	first := []Record{rec(1, "charge#0", StatusDone), rec(2, "undo#0", StatusDone, undoes("charge#0"))}
	child.Past = []Stretch{{Generation: 1, Attempt: 1, Records: first, Continued: true}}
	read := func(RunID) (View, error) { return child, nil }
	p, err := PlanReset(v, ResetRequest{From: "pay#0"}, read)
	if err != nil || !strings.Contains(fmt.Sprint(p.Notes), "generation 1: charge#0 was compensated") {
		t.Errorf("%v %v", p.Notes, err)
	}
	if _, err := PlanReset(v, ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0"}}, read); !errors.Is(err, ErrMisuse) {
		t.Errorf("an ended generation's key is final: %v", err)
	}
	first[1].Status, first[1].Definite = StatusFailed, false
	if _, err := PlanReset(v, ResetRequest{From: "pay#0"}, read); !errors.Is(err, ErrMisuse) {
		t.Errorf("unknown in generation 1: %v", err)
	}
	if _, err := PlanReset(v, ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0"}}, read); err == nil || strings.Contains(err.Error(), `KeepCompensated("pay#0"`) {
		t.Errorf("the call alone answers for generation 1, or is offered: %v", err)
	}
	if _, err := PlanReset(v, ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0/charge#0"}}, read); err != nil {
		t.Error(err)
	}
	child.Past[0].Continued = false // it started again since
	if _, err := PlanReset(v, ResetRequest{From: "pay#0"}, read); err != nil {
		t.Error(err)
	}
}

// TestPlanChildSaga: what undid an effect of a child that starts again becomes a
// new child too, and nothing is asked about what is inside it. An effect the child
// tried to give back itself is asked about, whatever undid the child. In a child that
// stays as it ended, nothing gets a new key, and an effect below it may be named.
func TestPlanChildSaga(t *testing.T) {
	link := func(call, run string) []ChildLink {
		return []ChildLink{{Run: RunID(run), Record: call + "#0", Identity: "i/" + call + "~h0#0"}}
	}
	top, kid := view(rec(1, "kid#0", StatusDone, kind(KindCall))), view(rec(1, "pay#0", StatusDone), rec(2, "back#0", StatusDone, undoes("pay#0")))
	top.Children = link("kid", "kid")
	kid.Status = RunDone
	below := view(rec(1, "charge#0", StatusDone), rec(2, "undo#0", StatusFailed, undoes("charge#0"))) // nobody knows
	plan := func(call string, req ResetRequest) error {
		kid.Records[0].Kind, kid.Records[1].Kind = KindDo, KindDo
		for i, r := range kid.Records {
			if r.ID == call {
				kid.Records[i].Kind = KindCall
			}
		}
		kid.Children = link(call, "below")
		req.From = "kid#0"
		_, err := PlanReset(top, req, func(id RunID) (View, error) { return map[RunID]View{"kid": kid, "below": below}[id], nil })
		return err
	}
	if err := plan("back", ResetRequest{}); err != nil {
		t.Errorf("a refund becomes a new child: %v", err)
	}
	if err := plan("pay", ResetRequest{}); err == nil || !strings.Contains(err.Error(), "child kid#0/pay#0 (below) made charge#0") {
		t.Errorf("a payment that may have given itself back becomes a new child: %v", err)
	}
	if err := plan("pay", ResetRequest{KeepDone: true, KeepCompensated: []string{"kid#0/pay#0/charge#0"}}); err != nil {
		t.Errorf("named below a child that stays: %v", err)
	}
}

// TestPlanKeptRunInChild: the answer that a Run effect in a child stands is
// taken, and the plan says that a child that starts again makes it again. It
// says nothing of a Do, which keeps its key, or of a child that stays.
func TestPlanKeptRunInChild(t *testing.T) {
	v := view(rec(1, "pay#0", StatusDone, kind(KindCall)))
	v.Children = []ChildLink{{Run: "c", Record: "pay#0", Identity: "i/pay~h0#0~call/kid"}}
	const again = "[child pay#0: hold#0 is a Run, which has a new key in every attempt, so this reset makes it again whatever the answer]"
	for name, c := range map[string]struct {
		effect []func(*Record)
		undo   Status
		keep   string
		done   bool // the child ended done, and KeepDone keeps it
		want   string
	}{
		"by its name":        {[]func(*Record){kind(KindRun)}, StatusFailed, "pay#0/hold#0", false, again},
		"its refund is done": {[]func(*Record){kind(KindRun)}, StatusDone, "pay#0/hold#0", false, again},
		"a Do":               {nil, StatusFailed, "pay#0/hold#0", false, "[]"},
		"a Do with no key":   {[]func(*Record){unkeyed}, StatusDone, "pay#0/hold#0", false, "[child pay#0: hold#0 is done, and is made again with no key a provider could match]"},
		"a child that stays": {[]func(*Record){kind(KindRun)}, StatusFailed, "pay#0/hold#0", true, "[]"},
	} {
		child := view(rec(1, "hold#0", StatusDone, c.effect...), rec(2, "void#0", c.undo, undoes("hold#0")))
		for i := range child.Records {
			child.Records[i].Keyed = child.Records[i].Kind == KindDo && child.Records[i].InputFP != "unkeyed"
		}
		if c.done {
			child.Status = RunDone
		}
		p, err := PlanReset(v, ResetRequest{From: "pay#0", KeepCompensated: []string{c.keep}, KeepDone: c.done}, func(RunID) (View, error) { return child, nil })
		if err != nil || fmt.Sprint(p.Notes) != c.want {
			t.Errorf("%s: %v, %v, want %s", name, p.Notes, err, c.want)
		}
	}
}

// TestPlanOneGeneration: a short name that only one generation has means that one.
func TestPlanOneGeneration(t *testing.T) {
	v := view(rec(1, "sub#0", StatusDone, kind(KindCall)))
	v.Children = []ChildLink{{Run: "c", Record: "sub#0", Identity: "i/sub~h0#0~call/kid"}}
	child := view(rec(1, "other#0", StatusDone))
	child.Generation = 2
	child.Past = []Stretch{{Generation: 1, Attempt: 1, Continued: true, Records: []Record{rec(1, "charge#0", StatusDone), rec(2, "undo#0", StatusFailed, undoes("charge#0"))}}}
	p, err := PlanReset(v, ResetRequest{From: "sub#0", KeepCompensated: []string{"sub#0/charge#0"}}, func(RunID) (View, error) { return child, nil })
	if err != nil || fmt.Sprint(p.Unsafe) != "map[sub#0/g1/charge#0:[undo#0]]" {
		t.Errorf("%v, %v", p.Unsafe, err)
	}
}

// TestPlanUnsent: a call that sent nothing has no key to move on from, and
// naming it says nothing about any other call.
func TestPlanUnsent(t *testing.T) {
	upload := rec(2, "upload#0", StatusFailed)
	upload.Request, upload.Definite = "", true
	hold := rec(1, "hold#0", StatusDone, kind(KindRun))
	hold.Request = ""
	v := view(hold, upload, rec(3, "void#0", StatusFailed, undoes("hold#0")))
	for want, next := range map[string][]string{"nobody knows whether void#0 undid hold#0": nil, "upload#0, which sent nothing": {"upload#0"}} {
		if p, err := PlanReset(v, ResetRequest{From: "hold#0", NextKey: next}, nil); !errors.Is(err, ErrMisuse) || !strings.Contains(err.Error(), want) {
			t.Errorf("NextKey %v: %v, raises %q", next, err, p.Raises)
		}
	}
}

// TestCompensatedBy: what undid an effect gets a new key with it, by the records
// a reset moves and by the marks on the effect; a request that has a new key in
// every attempt needs none.
func TestCompensatedBy(t *testing.T) {
	mark := func(request string, o Undone) Compensation {
		return Compensation{By: "u#0", Request: request, Attempt: 1, Outcome: o}
	}
	e := rec(1, "a#0", StatusDone)
	e.Compensation = []Compensation{mark("i/old~h0#0", UndoneDone), mark("i/phone~h0#0", UndoneSettled), mark("hold#0~a3", UndoneDone), mark("i/x~h0#0~a2", UndoneUnknown), mark("i/back~h0#0~call/a", UndoneDone)}
	moved := []Record{rec(2, "u#0", StatusDone, undoes("a#0")), rec(3, "other#0", StatusDone, undoes("b#0")), rec(4, "run#0", StatusDone, kind(KindRun), undoes("a#0")), rec(5, "no#0", StatusFailed, definite, undoes("a#0"))}
	if got, want := fmt.Sprint(e.compensatedBy(moved)), "[i/u~h0#0 i/no~h0#0 i/old~h0#0 i/phone~h0#0 i/back~h0#0~call/a]"; got != want {
		t.Errorf("%s\nwant %s", got, want)
	}
}

// showMarks are marks as they were asked and answered.
func showMarks(ms []Compensation) string {
	var out []string
	for _, m := range ms {
		out = append(out, strings.TrimRight(fmt.Sprintf("%s %s %d %s %s", m.By, m.Request, m.Attempt, m.Outcome, m.Was), " "))
	}
	return "[{" + strings.Join(out, "} {") + "}]"
}
