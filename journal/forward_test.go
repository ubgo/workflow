package journal

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

func attempt(n int) func(*Record) { return func(r *Record) { r.Attempt = n } }

// begun is when a call was first made.
func begun(n int64) func(*Record) { return func(r *Record) { r.Started = time.Unix(n, 0) } }

// want holds a plan to a part of its refusal, "" for a plan that goes ahead.
func want(t *testing.T, name string, err error, part string) {
	t.Helper()
	var f *ForwardError
	switch {
	case part == "" && err != nil:
		t.Errorf("%s: refused: %v", name, err)
	case part == "" || err != nil && strings.Contains(err.Error(), part) && errors.Is(err, ErrMisuse) && (errors.As(err, &f) || strings.Contains(part, "NextKey")):
	default:
		t.Errorf("%s: %v, want %q", name, err, part)
	}
	if f != nil {
		namesItsRuns(t, name, f)
	}
}

// runNamed finds the runs that a refusal names by their ids.
var runNamed = regexp.MustCompile(`\brun ([A-Za-z0-9_-]+)(?:[),]| in the place| took the end|, above)`)

// namesItsRuns holds each reason and way to the runs its words name: a host that
// hides runs compares Runs and never reads the words.
func namesItsRuns(t *testing.T, name string, f *ForwardError) {
	t.Helper()
	check := func(text string, runs []RunID) {
		for _, m := range runNamed.FindAllStringSubmatch(text, -1) {
			if !slices.Contains(runs, RunID(m[1])) {
				t.Errorf("%s: %q names run %s, which is not among its runs %v", name, text, m[1], runs)
			}
		}
	}
	for _, b := range f.Why {
		check(b.Text, b.Runs)
	}
	for _, w := range f.Ways {
		check(w.Text, w.Runs)
	}
}

// TestForward: what a reset may go back over in the run itself.
func TestForward(t *testing.T) {
	base := []Record{rec(1, "x#0", StatusDone, keyed), rec(2, "a#0", StatusDone, keyed), rec(3, "b#0", StatusDone, keyed), rec(4, "c#0", StatusFailed, keyed)}
	done := func(seq int64, key, of string) Record { return rec(seq, key, StatusDone, undoes(of), keyed) }
	lost := func(seq int64, key, of string, more ...func(*Record)) Record {
		return rec(seq, key, StatusFailed, append(more, undoes(of))...)
	}
	const twice, forget = "give it back a second time or forget that it was", "and this reset would forget that"
	for name, c := range map[string]struct {
		more []Record
		req  ResetRequest
		no   string // a part of the refusal
		way  string // and of its ways on
	}{
		"nothing given back":                        {nil, ResetRequest{From: "c#0"}, "", ""},
		"nothing given back, from the start":        {nil, ResetRequest{From: FromStart}, "", ""},
		"done, from before it":                      {[]Record{done(5, "ub#0", "b#0")}, ResetRequest{From: "c#0"}, "ub#0 gave back b#0, and this reset would " + twice, "Ways on: start a new run"},
		"done, from what it gave back":              {[]Record{done(5, "ub#0", "b#0")}, ResetRequest{From: "b#0"}, "ub#0 gave back b#0, and this reset would make b#0 again", "Ways on: start a new run"},
		"done, from the start":                      {[]Record{done(5, "ub#0", "b#0")}, ResetRequest{From: FromStart}, "make b#0 again", ""},
		"done, from itself":                         {[]Record{done(5, "ub#0", "b#0")}, ResetRequest{From: "ub#0"}, twice, ""},
		"done, from after it":                       {[]Record{done(5, "ub#0", "b#0"), rec(6, "d#0", StatusFailed)}, ResetRequest{From: "d#0"}, "", ""},
		"done, and there is something after it":     {[]Record{done(5, "ub#0", "b#0"), rec(6, "d#0", StatusFailed)}, ResetRequest{From: "c#0"}, twice, "reset from d#0, which was made after the last compensation; or start a new run"},
		"a definite no":                             {[]Record{lost(5, "ub#0", "b#0", keyed, definite)}, ResetRequest{From: "b#0"}, "", ""},
		"unknown, from before it":                   {[]Record{lost(5, "ub#0", "b#0", keyed)}, ResetRequest{From: "c#0"}, "ub#0 may have given back b#0, " + forget, "reset from ub#0, which sends it again under its own key; or start"},
		"unknown, from what it may have given back": {[]Record{lost(5, "ub#0", "b#0", keyed)}, ResetRequest{From: "b#0"}, "make b#0 again", "reset from ub#0"},
		"unknown, from itself":                      {[]Record{lost(5, "ub#0", "b#0", keyed)}, ResetRequest{From: "ub#0"}, "", ""},
		"unknown and without a key, from itself":    {[]Record{lost(5, "ub#0", "b#0")}, ResetRequest{From: "ub#0"}, "ub#0 has no key. Check the provider", "ask the provider what became of b#0"},
		"an unknown Run, from itself":               {[]Record{lost(5, "ub#0", "b#0", kind(KindRun), keyed)}, ResetRequest{From: "ub#0"}, "ub#0 has no key. Check the provider", ""},
		"one done, from an unknown one after it":    {[]Record{done(5, "ub#0", "b#0"), lost(6, "ua#0", "a#0", keyed)}, ResetRequest{From: "ua#0"}, "", ""},
		"one done, from before both":                {[]Record{done(5, "ub#0", "b#0"), lost(6, "ua#0", "a#0", keyed)}, ResetRequest{From: "ub#0"}, twice, "reset from ua#0"},
		"an unknown one before a done one":          {[]Record{lost(5, "ub#0", "b#0", keyed), done(6, "ua#0", "a#0")}, ResetRequest{From: "ub#0"}, "ua#0 gave back a#0, and this reset would " + twice, "Ways on: start a new run"},
		"two unknown ones, from the first":          {[]Record{lost(5, "ub#0", "b#0", keyed), lost(6, "ua#0", "a#0", keyed)}, ResetRequest{From: "ub#0"}, "", ""},
		"two unknown ones, from the second":         {[]Record{lost(5, "ub#0", "b#0", keyed), lost(6, "ua#0", "a#0", keyed)}, ResetRequest{From: "ua#0"}, "", ""},
		"given back in two parts, one unknown":      {[]Record{done(5, "u1#0", "b#0"), lost(6, "u2#0", "b#0", keyed)}, ResetRequest{From: "c#0"}, "u2#0 may have given back b#0", "reset from u2#0"},
		"given back in two parts, from between":     {[]Record{done(5, "u1#0", "b#0"), rec(6, "d#0", StatusFailed), done(7, "u2#0", "b#0")}, ResetRequest{From: "d#0"}, "u2#0 gave back b#0, and this reset would " + twice, "Ways on: start a new run"},
		"a read is no compensation":                 {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"), readOnly)}, ResetRequest{From: "b#0"}, "", ""},
		"nor is a call with no effect":              {[]Record{rec(5, "ub#0", StatusDone, undoes("b#0"), noEffect)}, ResetRequest{From: "b#0"}, "", ""},
		"one that sent nothing":                     {[]Record{lost(5, "ub#0", "b#0", func(r *Record) { r.Request = "" })}, ResetRequest{From: "b#0"}, "", ""},
		"NextKey for one that is done":              {[]Record{done(5, "ub#0", "b#0"), rec(6, "d#0", StatusFailed)}, ResetRequest{From: "d#0", NextKey: []string{"ub#0"}}, "NextKey names ub#0, which gave back b#0", ""},
		"NextKey for an unknown one":                {[]Record{lost(5, "ub#0", "b#0", keyed)}, ResetRequest{From: "ub#0", NextKey: []string{"ub#0"}}, "NextKey names ub#0, which may have given back b#0", ""},
		"NextKey for one that got a no":             {[]Record{lost(5, "ub#0", "b#0", keyed, definite)}, ResetRequest{From: "ub#0", NextKey: []string{"ub#0"}}, "", ""},
		"NextKey for what was given back":           {[]Record{done(5, "ub#0", "b#0")}, ResetRequest{From: "b#0", NextKey: []string{"b#0"}}, "make b#0 again", ""},
		"NextKey for what came before all of it":    {[]Record{done(5, "ub#0", "b#0")}, ResetRequest{From: "x#0", NextKey: []string{"x#0"}}, "make b#0 again", ""},
		"nothing after the last one waits or runs":  {[]Record{done(5, "ub#0", "b#0"), rec(6, "s#0", StatusDone, func(r *Record) { r.Kind = KindEvent })}, ResetRequest{From: "c#0"}, twice, "Ways on: start a new run"},
	} {
		v := view(append(slices.Clone(base), c.more...)...)
		_, err := PlanReset(v, c.req, nil)
		want(t, name, err, c.no)
		if err != nil && !strings.Contains(err.Error(), c.way) {
			t.Errorf("%s: %v, want the way on %q", name, err, c.way)
		}
	}
}

// TestForwardPast: the run's older attempts count as its last one does, for this
// generation alone.
func TestForwardPast(t *testing.T) {
	a := rec(1, "a#0", StatusDone, keyed)
	for name, c := range map[string]struct {
		now  []Record
		past Stretch
		from string
		no   string
	}{
		"given back by the attempt before":      {[]Record{a, rec(2, "b#0", StatusFailed)}, Stretch{Instance: "i", Attempt: 1, Records: []Record{rec(3, "ua#0", StatusDone, undoes("a#0"), keyed)}}, "b#0", "ua#0 of attempt 1 gave back a#0"},
		"unknown there":                         {[]Record{a, rec(2, "b#0", StatusFailed)}, Stretch{Instance: "i", Attempt: 1, Records: []Record{rec(3, "ua#0", StatusFailed, undoes("a#0"), keyed)}}, "b#0", "resume the run on code whose path makes ua#0 again"},
		"unknown there, and a no since":         {[]Record{a, rec(2, "ua#0", StatusFailed, undoes("a#0"), keyed, definite, attempt(2))}, Stretch{Instance: "i", Attempt: 1, Records: []Record{rec(3, "ua#0", StatusFailed, undoes("a#0"), keyed)}}, "a#0", ""},
		"unknown there without a key, and a no": {[]Record{a, rec(2, "ua#0", StatusFailed, undoes("a#0"), definite, attempt(2))}, Stretch{Instance: "i", Attempt: 1, Records: []Record{rec(3, "ua#0", StatusFailed, undoes("a#0"))}}, "a#0", "may have given back a#0"},
		"done there, and unknown since":         {[]Record{a, rec(2, "ua#0", StatusFailed, undoes("a#0"), keyed, attempt(2))}, Stretch{Instance: "i", Attempt: 1, Records: []Record{rec(3, "ua#0", StatusDone, undoes("a#0"), keyed)}}, "ua#0", "a second time"},
		"an older generation is over":           {[]Record{a, rec(2, "b#0", StatusFailed)}, Stretch{Instance: "older", Attempt: 1, Continued: true, Records: []Record{a, rec(3, "ua#0", StatusDone, undoes("a#0"), keyed)}}, "a#0", ""},
	} {
		v := view(c.now...)
		v.Attempt, c.past.Generation, v.Past = 2, 1, []Stretch{c.past}
		if c.past.Continued {
			v.Generation = 2
		}
		_, err := PlanReset(v, ResetRequest{From: c.from}, nil)
		want(t, name, err, c.no)
	}
}

// TestForwardBelow: what a child gave back itself stands in the way of its call,
// whatever attempt, generation or depth it is in.
func TestForwardBelow(t *testing.T) {
	saga := func(refund Status) []Record {
		return []Record{rec(1, "charge#0", StatusDone, keyed), rec(2, "back#0", refund, undoes("charge#0"), keyed)}
	}
	plain := []Record{rec(1, "charge#0", StatusDone, keyed)}
	for name, c := range map[string]struct {
		change func(kid *View, below map[RunID]View)
		keep   bool
		no     string
	}{
		"nothing given back":  {func(k *View, _ map[RunID]View) { k.Records = plain }, false, ""},
		"given back":          {func(k *View, _ map[RunID]View) { k.Records = saga(StatusDone) }, false, "pay#0/back#0 (run kid) gave back charge#0, and this reset would make pay#0 again"},
		"unknown":             {func(k *View, _ map[RunID]View) { k.Records = saga(StatusFailed) }, false, "may have given back charge#0"},
		"done, and kept so":   {func(k *View, _ map[RunID]View) { k.Records, k.Status = saga(StatusDone), RunDone }, true, ""},
		"failed, so not kept": {func(k *View, _ map[RunID]View) { k.Records = saga(StatusDone) }, true, "gave back charge#0"},
		"in an older attempt": {func(k *View, _ map[RunID]View) {
			k.Attempt, k.Past = 2, []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Records: saga(StatusDone)}}
		}, false, "gave back charge#0"},
		"in an older generation": {func(k *View, _ map[RunID]View) {
			k.Generation, k.Past = 2, []Stretch{{Instance: "g1", Generation: 1, Attempt: 1, Continued: true, Records: saga(StatusDone)}}
		}, false, "pay#0/g1/back#0 (run kid) gave back charge#0"},
		"in a pruned generation": {func(k *View, _ map[RunID]View) {
			k.Generation, k.Past = 2, []Stretch{{Generation: 1, Pruned: &PrunedStretch{GaveBack: true}}}
		}, false, "generation 1 of pay#0 (run kid), which was pruned, gave something back, or may have"},
		"a pruned generation that did not": {func(k *View, _ map[RunID]View) {
			k.Generation, k.Past = 2, []Stretch{{Generation: 1, Pruned: &PrunedStretch{}}}
		}, false, ""},
		"two levels down": {func(k *View, below map[RunID]View) {
			k.Records = []Record{rec(1, "sub#0", StatusDone, kind(KindCall))}
			k.Children = []ChildLink{{Run: "sub", Record: "sub#0", Identity: "s"}}
			below["sub"] = View{Run: "sub", Status: RunDone, Instance: "s", Generation: 1, Attempt: 1, Records: saga(StatusDone)}
		}, false, "pay#0/sub#0/back#0 (run sub) gave back charge#0"},
		"in a detached run below": {func(k *View, below map[RunID]View) {
			k.Records = []Record{rec(1, "sub#0", StatusDone, kind(KindSpawn))}
			k.Children = []ChildLink{{Run: "sub", Record: "sub#0", Identity: "s", Detached: true}}
			below["sub"] = View{Run: "sub", Status: RunWaiting, Instance: "s", Generation: 1, Attempt: 1, Records: saga(StatusDone)}
		}, false, "(run sub) gave back charge#0"},
		"gone": {func(_ *View, below map[RunID]View) { below["gone"] = View{} }, false, ""},
	} {
		v := view(rec(1, "pay#0", StatusFailed, kind(KindCall)), rec(2, "z#0", StatusFailed))
		v.Records[0].Request = "id"
		v.Children = []ChildLink{{Run: "kid", Record: "pay#0", Identity: "id"}}
		kid := View{Run: "kid", Key: "id", Status: RunFailed, Instance: "i", Generation: 1, Attempt: 1}
		runs := map[RunID]View{}
		c.change(&kid, runs)
		if _, gone := runs["gone"]; !gone {
			runs["kid"] = kid
		}
		_, err := PlanReset(v, ResetRequest{From: "pay#0", KeepDone: c.keep}, reader(runs))
		want(t, name, err, c.no)
		if _, err := PlanReset(v, ResetRequest{From: "z#0"}, reader(runs)); err != nil { // the child stays as it is
			t.Errorf("%s, from after the child: %v", name, err)
		}
	}
}

// TestForwardAbove: a run whose call something above gave back, or may have,
// is not reset alone.
func TestForwardAbove(t *testing.T) {
	kid := View{Run: "kid", Key: "id", Status: RunFailed, Instance: "k", Generation: 1, Attempt: 1, Parent: &Parent{Run: "top"}, Records: []Record{rec(1, "a#0", StatusFailed, keyed)}}
	for name, c := range map[string]struct {
		undo []Record
		no   string
	}{
		"nothing":                         {nil, ""},
		"given back":                      {[]Record{rec(2, "void#0", StatusDone, undoes("pay#0"), keyed)}, "void#0 of run top, above this one, gave back pay#0, which leads here"},
		"unknown":                         {[]Record{rec(2, "void#0", StatusFailed, undoes("pay#0"), keyed)}, "may have given back pay#0"},
		"a no":                            {[]Record{rec(2, "void#0", StatusFailed, undoes("pay#0"), keyed, definite)}, ""},
		"something else, before the call": {[]Record{rec(2, "void#0", StatusDone, undoes("other#0"), keyed, begun(1))}, ""},
		"something else, before the call, the clock set back": {[]Record{rec(2, "void#0", StatusDone, undoes("other#0"), keyed, begun(5))}, ""},
		"something else, since the call, the clock set back":  {[]Record{rec(4, "void#0", StatusDone, undoes("other#0"), keyed, begun(1))}, "gave back other#0 after it made pay#0"},
		"something else, since the call":                      {[]Record{rec(4, "void#0", StatusDone, undoes("other#0"), keyed, begun(3))}, "void#0 of run top, above this one, gave back other#0 after it made pay#0, which leads here"},
		"something else, nobody knows":                        {[]Record{rec(4, "void#0", StatusFailed, undoes("other#0"), keyed, begun(3))}, "may have given back other#0"},
	} {
		top := view(append([]Record{rec(3, "pay#0", StatusFailed, kind(KindCall), begun(2))}, c.undo...)...)
		top.Run, top.Children = "top", []ChildLink{{Run: "kid", Record: "pay#0", Identity: "id"}}
		_, err := PlanReset(kid, ResetRequest{From: "a#0"}, reader(map[RunID]View{"top": top}))
		want(t, name, err, c.no)
		low := kid // and one level further down
		low.Run, low.Parent = "low", &Parent{Run: "kid"}
		mid := kid
		mid.Children, mid.Records = []ChildLink{{Run: "low", Record: "a#0", Identity: "l"}}, []Record{rec(1, "a#0", StatusFailed, kind(KindCall))}
		_, err = PlanReset(low, ResetRequest{From: "a#0"}, reader(map[RunID]View{"top": top, "kid": mid}))
		want(t, name+", two levels up", err, c.no)
	}
	p, err := PlanReset(kid, ResetRequest{From: "a#0"}, reader(nil))
	if err != nil || !strings.Contains(strings.Join(p.Notes, "\n"), "run top, which called kid, is gone") {
		t.Errorf("the run above is gone: %q, %v", p.Notes, err)
	}
	if _, err := PlanReset(kid, ResetRequest{From: "a#0"}, nil); !errors.Is(err, ErrMisuse) {
		t.Errorf("no way to read the run above: %v", err)
	}
}

// TestForwardUndoing: a run that is itself part of giving something back does no
// work twice that nothing can match.
func TestForwardUndoing(t *testing.T) {
	for name, c := range map[string]struct {
		more []func(*Record)
		req  ResetRequest
		no   string
	}{
		"a key":                         {[]func(*Record){keyed}, ResetRequest{From: "a#0"}, ""},
		"no key":                        {nil, ResetRequest{From: "a#0"}, "this run is part of giving something back, and this reset could do it twice: a#0 has no key"},
		"no key, and a no":              {[]func(*Record){definite}, ResetRequest{From: "a#0"}, ""},
		"no key, before the point":      {nil, ResetRequest{From: "b#0"}, ""},
		"a new key for what may be":     {[]func(*Record){keyed}, ResetRequest{From: "a#0", NextKey: []string{"a#0"}}, "NextKey names a#0, which is done or may be"},
		"a new key for what got its no": {[]func(*Record){keyed, definite}, ResetRequest{From: "a#0", NextKey: []string{"a#0"}}, ""},
		"it was done, then got a no": {[]func(*Record){keyed, definite, func(r *Record) { r.Attempt, r.Request = 2, "i/partB" }},
			ResetRequest{From: "a#0", NextKey: []string{"a#0"}}, "NextKey names a#0, which is done or may be"},
		"another request was done at its place": {[]func(*Record){keyed, definite, func(r *Record) { r.Attempt, r.Request = 2, "i/partC" }},
			ResetRequest{From: "a#0", NextKey: []string{"a#0"}}, ""},
	} {
		v := view(rec(1, "a#0", StatusFailed, c.more...), rec(2, "b#0", StatusFailed, keyed, definite))
		v.Parent = &Parent{Run: "gone", Undoing: true}
		if v.Records[0].Attempt == 2 { // attempt 1 gave part A back at this place, and part B at the next one
			v.Attempt = 2
			v.Past = []Stretch{older(1, rec(1, "a#0", StatusDone, keyed, request("i/partA")), rec(2, "a#1", StatusDone, keyed, request("i/partB")))}
		}
		_, err := PlanReset(v, c.req, reader(nil))
		want(t, name, err, c.no)
	}
	for keyed, no := range map[bool]string{true: "", false: "~body never read its key"} {
		v := View{Run: "r", Status: RunFailed, Instance: "i", Generation: 1, Attempt: 1, BodyKey: BodyKey("i"), BodyEnd: BodyUnknown, BodyKeyed: keyed, Parent: &Parent{Run: "gone", Undoing: true}}
		_, err := PlanReset(v, ResetRequest{From: FromBody}, reader(nil))
		want(t, fmt.Sprint("a plain job that read its key ", keyed), err, no)
	}
}

// TestForwardEffects: the refusal and the plan list all that the run and those
// below it did, each effect once for each key it was sent under.
func TestForwardEffects(t *testing.T) {
	v := view(rec(1, "a#0", StatusDone, keyed), rec(2, "pay#0", StatusDone, kind(KindCall)), rec(3, "b#0", StatusFailed, keyed, attempt(3)), rec(4, "ua#0", StatusDone, undoes("a#0"), keyed), rec(5, "c#0", StatusFailed, keyed, definite, attempt(3)))
	v.Attempt, v.Declines = 3, map[string]int{rec(3, "b#0", StatusDone).Request: 1}
	v.Past = []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Records: []Record{rec(3, "b#0", StatusDone, keyed)}}, {Instance: "i", Generation: 1, Attempt: 2, Records: []Record{rec(3, "b#0", StatusFailed, keyed, attempt(2))}}}
	v.Children = []ChildLink{{Run: "kid", Record: "pay#0", Identity: "id"}}
	kid := View{Run: "kid", Key: "id", Status: RunWaiting, Instance: "k", Generation: 1, Attempt: 1, Records: []Record{rec(1, "x#0", StatusDone, keyed)}}
	const list = "[a#0 given back by ua#0 b#0 may stand b#0 stands pay#0 (run kid) still runs pay#0/x#0 stands]"
	_, err := PlanReset(v, ResetRequest{From: "a#0"}, reader(map[RunID]View{"kid": kid}))
	var f *ForwardError
	if !errors.As(err, &f) || fmt.Sprint(f.Effects) != list {
		t.Fatalf("%v\nwant %s", err, list)
	}
	if w := strings.Join(textsOf(f.Ways), "; "); !strings.Contains(w, "but first let end what still runs, or cancel it if you cannot wait: pay#0 (run kid)") || !strings.Contains(w, "sends again what still stands, or may: b#0 (attempt 3), b#0 (attempt 2), pay#0/x#0. To give that back instead, call undo.Run on this one") {
		t.Error(w)
	}
	v.Key = "o1"
	_, err = PlanReset(v, ResetRequest{From: "a#0"}, reader(map[RunID]View{"kid": kid}))
	if err == nil || !strings.Contains(err.Error(), "start a new run, but first cancel this one, which holds the key o1") {
		t.Error(err)
	}
	v.Key = ""
	kid.Parent = &Parent{Run: "r", Undoing: true} // the same run, as part of a compensation: it is let end
	_, err = PlanReset(v, ResetRequest{From: "a#0"}, reader(map[RunID]View{"kid": kid}))
	if !errors.As(err, &f) || !strings.Contains(strings.Join(textsOf(f.Ways), "; "), "let this end, which still gives something back: pay#0 (run kid)") {
		t.Error(err)
	}
	kid.Parent = nil
	for _, isRefund := range []bool{false, true} { // the run above it is gone: undo.Run refuses it, and a refund is never undone
		under := v
		under.Parent = &Parent{Run: "gone", Undoing: isRefund}
		_, err = PlanReset(under, ResetRequest{From: "a#0"}, reader(map[RunID]View{"kid": kid}))
		if !errors.As(err, &f) {
			t.Fatal(err)
		}
		if w := strings.Join(textsOf(f.Ways), "; "); !strings.Contains(w, "sends again what still stands") || strings.Contains(w, "undo.Run") {
			t.Errorf("under a run that is gone, a refund %v: %s", isRefund, w)
		}
	}
	p, err := PlanReset(v, ResetRequest{From: "c#0"}, reader(map[RunID]View{"kid": kid}))
	if err != nil || fmt.Sprint(p.Effects) != list {
		t.Errorf("the plan lists %v, %v", p.Effects, err)
	}
}

// TestForwardOwed: a pass is told which compensations of its generation's
// history it has to make again as they were.
func TestForwardOwed(t *testing.T) {
	st := func(undoing bool, past, now []Record) *RunState {
		s := &RunState{
			StateIdentity:   StateIdentity{Run: "r"},
			StateGeneration: StateGeneration{Instance: "i"},
			StateAttempt:    StateAttempt{Attempt: 2},
			StateRecords:    StateRecords{Calls: map[string]*Stored{}},
			StateHistory:    StateHistory{Past: []*PastState{{Instance: "i", Attempt: 1, Generation: 1}}},
		}
		if undoing {
			s.Parent = &Parent{Run: "p", Undoing: true}
		}
		for _, r := range past {
			s.Past[0].Records = append(s.Past[0].Records, &Stored{Record: r})
		}
		for _, r := range now {
			s.Calls[r.Key] = &Stored{Record: r}
		}
		return s
	}
	a, back := rec(1, "a#0", StatusDone, keyed), rec(2, "back#0", StatusFailed, undoes("a#0"), keyed)
	no := rec(2, "back#0", StatusFailed, undoes("a#0"), keyed, definite)
	for name, c := range map[string]struct {
		st   *RunState
		want string
	}{
		"one nobody knows about":      {st(false, []Record{back}, []Record{a}), "[{a#0 back#0 i/back~h0#0 1 do  true}]"},
		"one that got its no":         {st(false, []Record{no}, []Record{a}), "[]"},
		"only an effect":              {st(false, []Record{a}, nil), "[]"},
		"a run that undoes something": {st(true, []Record{a, no}, nil), "[{ a#0 i/a~h0#0 1 do  true}]"},
	} {
		if got := fmt.Sprint(c.st.owed()); got != c.want {
			t.Errorf("%s: %s, want %s", name, got, c.want)
		}
	}
	first := st(false, nil, []Record{a, back})
	first.Past = nil
	if got := first.owed(); len(got) != 0 {
		t.Errorf("a first attempt owes %v", got)
	}
}

// groupDone is the Done that the group of a Spawn of the run "k" sent. An older release
// saved one of no items with no counts.
func groupDone(key, end string) Record {
	at := Address{Instance: "k", Attempt: 1, Key: key}
	return Record{Key: "~in/" + at.GroupSignal(), ID: at.GroupSignal(), Kind: KindSignal, Status: StatusDone, Seq: 2, Output: []byte(end)}
}

// TestForwardUnrepeatable: a compensating call that nobody knows about is made
// again from itself only while everything its run did, and all below it, can be
// matched by a key. The run that gives something back is held to the same.
func TestForwardUnrepeatable(t *testing.T) {
	sent := []Record{rec(1, "bank#0", StatusFailed, keyed)}
	for name, c := range map[string]struct {
		change func(kid *View)
		gone   bool
		no     string
	}{
		"all of it has a key":       {func(*View) {}, false, ""},
		"one has none":              {func(k *View) { k.Records = []Record{rec(1, "bank#0", StatusFailed)} }, false, "back#0/bank#0 has no key"},
		"its run is gone":           {func(*View) {}, true, "back#0 (run kid) is gone"},
		"a generation was pruned":   {func(k *View) { k.Past = []Stretch{{Generation: 1, Pruned: &PrunedStretch{Stood: true}}} }, false, "generation 1 of back#0 was pruned"},
		"one that did nothing was":  {func(k *View) { k.Past = []Stretch{{Generation: 1, Pruned: &PrunedStretch{}}} }, false, ""},
		"it went on as another one": {func(k *View) { k.FirstInstance = "first" }, false, "back#0 continued as new after it did something"},
		"that one did a Spawn of no items": {func(k *View) {
			k.FirstInstance, k.Records = "first", []Record{rec(1, "each#0", StatusDone, kind(KindSpawn)), groupDone("each#0", `{"Children":[]}`)}
		}, false, ""},
		"that one did a Spawn of an item": {func(k *View) {
			k.FirstInstance, k.Records = "first", []Record{rec(1, "each#0", StatusDone, kind(KindSpawn)), groupDone("each#0", `{"Succeeded":1,"Children":[{}]}`)}
		}, false, "back#0 continued as new after it did something"},
		"its body never read a key":  {func(k *View) { k.Records, k.BodyKey, k.BodyEnd = nil, BodyKey("k"), BodyUnknown }, false, "back#0/~body never read its key"},
		"its body did, for its work": {func(k *View) { k.Records, k.BodyKey, k.BodyEnd, k.BodyKeyed = nil, BodyKey("k"), BodyUnknown, true }, false, ""},
	} {
		kid := View{Run: "kid", Key: "id", Status: RunFailed, Instance: "k", FirstInstance: "k", Generation: 2, Attempt: 1, Records: sent}
		c.change(&kid)
		runs := map[RunID]View{"kid": kid}
		if c.gone {
			runs = nil
		}
		v := view(rec(1, "a#0", StatusDone, keyed), rec(2, "back#0", StatusFailed, kind(KindCall), undoes("a#0"), func(r *Record) { r.Request = "id" }))
		v.Children = []ChildLink{{Run: "kid", Record: "back#0", Identity: "id"}}
		_, err := PlanReset(v, ResetRequest{From: "back#0"}, reader(runs))
		want(t, name, err, c.no)
		v = view(rec(1, "back#0", StatusFailed, kind(KindCall)))
		v.Children, v.Parent = []ChildLink{{Run: "kid", Record: "back#0", Identity: "id"}}, &Parent{Run: "above", Undoing: true}
		_, err = PlanReset(v, ResetRequest{From: "back#0"}, reader(runs))
		want(t, name+", below a run that gives something back", err, c.no)
	}
}

// A run that gives something back had a child only in an earlier attempt, and
// that child did a thing without a key. The write that starts the child again
// stops, so the plan looks there too and refuses.
func TestForwardPlanOfAnUndoingRunLooksIntoEarlierChildren(t *testing.T) {
	v := view(rec(1, "how#0", StatusFailed, kind(KindRun), readOnly))
	v.Parent, v.Attempt = &Parent{Run: "gone", Undoing: true}, 2
	v.Past = []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Called: true,
		Records:  []Record{func() Record { r := rec(2, "sub#0", StatusFailed, kind(KindCall)); r.Request = "s"; return r }()},
		Children: []ChildLink{{Run: "sub", Record: "sub#0", Identity: "s"}}}}
	sub := View{Run: "sub", Key: "s", Status: RunCancelled, Instance: "x", Generation: 1, Attempt: 1, Records: []Record{rec(1, "back#0", StatusDone)}}
	_, err := PlanReset(v, ResetRequest{From: "how#0"}, reader(map[RunID]View{"sub": sub}))
	want(t, "a child of an earlier attempt did a thing without a key", err, "sub#0/back#0 has no key")
}

// A read on a Compensating ctx is no compensation, so a reset from it is no
// reset from one, and it forgets the unknown refund after it.
func TestForwardReadOnACompensatingCtxIsNoException(t *testing.T) {
	v := view(rec(1, "a#0", StatusDone, keyed), rec(2, "look#0", StatusDone, kind(KindRun), undoes("a#0"), readOnly), rec(3, "ua#0", StatusFailed, undoes("a#0"), keyed))
	if _, err := PlanReset(v, ResetRequest{From: "look#0"}, nil); !errors.As(err, new(*ForwardError)) {
		t.Errorf("allowed: %v", err)
	}
}

// TestForwardOwedBody: the work of a plain job's body is owed by a run that gives
// something back, until the same key got a definite no.
func TestForwardOwedBody(t *testing.T) {
	past := func(attempt int, end BodyEnd) *PastState {
		return &PastState{Instance: "i", Attempt: attempt, Generation: 1, BodyKey: BodyKey("i"), BodyEnd: end, BodyKeyed: true}
	}
	for _, c := range []struct {
		want int
		ends []BodyEnd
	}{
		{1, []BodyEnd{BodyUnknown}},
		{0, []BodyEnd{BodyUnknown, BodyNo}},
		{1, []BodyEnd{BodyDone, BodyNo}}, // the provider had forgotten the key: the refund stands
	} {
		want, ends := c.want, c.ends
		st := &RunState{
			StateIdentity:   StateIdentity{Run: "r"},
			StateGeneration: StateGeneration{Instance: "i"},
			StateAttempt:    StateAttempt{Attempt: len(ends) + 1},
			StateRecords:    StateRecords{Calls: map[string]*Stored{}},
			StateFamily:     StateFamily{Parent: &Parent{Run: "p", Undoing: true}},
		}
		for i, e := range ends {
			st.Past = append(st.Past, past(i+1, e))
		}
		if got := st.owed(); len(got) != want || want == 1 && got[0] != (OwedCall{Key: FromBody, Request: BodyKey("i"), Attempt: 1}) {
			t.Errorf("after %v it owes %+v", ends, got)
		}
	}
}

// TestForwardWaysOfAChild: a way on that resets a child alone is named only while
// its caller has not taken its end, and for an item of a Spawn it says so.
func TestForwardWaysOfAChild(t *testing.T) {
	kid := view(rec(1, "a#0", StatusDone, keyed), rec(2, "b#0", StatusFailed, keyed), rec(3, "ua#0", StatusFailed, undoes("a#0"), keyed))
	kid.Run = "kid"
	call := rec(1, "pay#0", StatusWaiting, kind(KindCall))
	for name, c := range map[string]struct {
		status Status
		size   int
		way    string
	}{
		"not taken": {StatusWaiting, 0, "reset from ua#0, which sends it again under its own key; or"},
		"taken":     {StatusFailed, 0, "Ways on: start a new run"},
		"an item":   {StatusDone, 2, "under its own key, unless run top took the end of this one; or"},
	} {
		call.Status = c.status
		top := view(call)
		top.Run, top.Children = "top", []ChildLink{{Run: "kid", Record: "pay#0", Identity: "id"}}
		kid.Parent = &Parent{Run: "top", Size: c.size, Address: Address{Instance: top.Instance, Attempt: top.Attempt, Key: "pay#0"}.String()}
		_, err := PlanReset(kid, ResetRequest{From: "b#0"}, reader(map[RunID]View{"top": top}))
		if err == nil || !strings.Contains(err.Error(), c.way) {
			t.Errorf("%s: %v, want %q", name, err, c.way)
		}
	}
}

// A compensating child read something, continued as new, and gave the
// money back in the body of its second generation, under a key that names that
// generation. Made again it reads again, may continue with another input, and so
// gives the money back under another key.
func TestForwardBodyOfALaterGeneration(t *testing.T) {
	kid := View{Run: "kid", Key: "id", Status: RunFailed, Instance: "k2", FirstInstance: "k1", Generation: 2, Attempt: 1,
		BodyKey: BodyKey("k2"), BodyEnd: BodyUnknown, BodyKeyed: true,
		Past: []Stretch{{Instance: "k1", Generation: 1, Attempt: 1, Continued: true, Called: true, BodyKey: BodyKey("k1"), BodyEnd: BodyDone,
			Records: []Record{rec(1, "balance#0", StatusDone, kind(KindRun), readOnly)}}}}
	runs := reader(map[RunID]View{"kid": kid})

	v := view(rec(1, "a#0", StatusDone, keyed), rec(2, "back#0", StatusFailed, kind(KindCall), undoes("a#0"), func(r *Record) { r.Request = "id" }))
	v.Children = []ChildLink{{Run: "kid", Record: "back#0", Identity: "id"}}
	if _, err := PlanReset(v, ResetRequest{From: "back#0"}, runs); !errors.As(err, new(*ForwardError)) {
		t.Errorf("a refund in the body of a later generation may be made twice, and the reset is allowed: %v", err)
	}

	v = view(rec(1, "back#0", StatusFailed, kind(KindCall)))
	v.Children, v.Parent = []ChildLink{{Run: "kid", Record: "back#0", Identity: "id"}}, &Parent{Run: "above", Undoing: true}
	if _, err := PlanReset(v, ResetRequest{From: "back#0"}, runs); !errors.As(err, new(*ForwardError)) {
		t.Errorf("the same, below a run that gives something back: %v", err)
	}
}
