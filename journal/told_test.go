package journal

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// What a plan and a page tell of what a call leaves behind when it is made with
// another input: nobody is asked about it.

// The plan names what stands of the child, and before it each run that may still
// act, whatever saved it has.
func TestTheRunsLeftBehindAreNamed(t *testing.T) {
	card := does("card#0", "kid/card")
	for name, c := range map[string]struct {
		kid      View
		detached bool
		want     string // "": no note
	}{
		"ended with a charge":     {kid: View{Status: RunFailed, Records: []Record{card}}, want: "card#0 stands"},
		"ended with nothing":      {kid: View{Status: RunFailed}},
		"asked to stop, runs":     {kid: View{Status: RunRunning, CancelAsked: true, Records: []Record{card}}, want: "it was asked to stop, and may act until it has, card#0 stands"},
		"detached, goes on":       {kid: View{Status: RunWaiting}, detached: true, want: "it has not ended, and may still act (run kid)"},
		"stops with the call":     {kid: View{Status: RunWaiting}, want: "it was asked to stop, and may act until it has"},
		"a run below it is gone":  {kid: View{Status: RunFailed, Children: []ChildLink{{Run: "lost", Record: "k#0", Identity: "k"}}}, want: "k#0 is gone, so nobody can say what it made"},
		"a run below it still is": {kid: View{Status: RunFailed, Children: []ChildLink{{Run: "below", Record: "k#0", Identity: "k", Detached: true}}}, want: "k#0 has not ended, and may still act (run below)"},
	} {
		c.kid.Run, c.kid.Attempt, c.kid.Generation = "kid", 1, 1
		p, read := paidBy(c.kid, 0)
		p.Records = append([]Record{does("cart#0", "id/cart", func(r *Record) { r.Kind, r.ReadOnly = KindRun, true })}, p.Records...)
		p.Children[0].Detached = c.detached
		plan, err := PlanReset(p, ResetRequest{From: "cart#0"}, read)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := slices.DeleteFunc(plan.Notes, func(s string) bool { return !strings.Contains(s, "with another input this time") })
		want := []string{}
		if c.want != "" {
			want = append(want, "pay#0: if it is made with another input this time, child kid stays as it is: "+c.want)
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: %q, want %q", name, got, want)
		}
	}
}

// The plan names the calls of a child whose key holds only with the input they
// had: an effect that stands or may, with a call before it that runs again.
func TestCallsInAChildThatMayBeOther(t *testing.T) {
	first := does("quote#0", "", func(r *Record) { r.Kind, r.ReadOnly, r.Seq = KindRun, true, 1 })
	card := func(change ...func(*Record)) Record {
		return does("card#0", "kid/card", append([]func(*Record){keyed, func(r *Record) { r.Seq = 2 }}, change...)...)
	}
	for name, c := range map[string]struct {
		recs []Record
		past []Stretch
		body BodyEnd // how the body of the last generation ended, which saved no call but read its key
		want string
	}{
		"after a read":                      {recs: []Record{first, card()}, want: "card#0"},
		"first":                             {recs: []Record{card()}},
		"after a sleep":                     {recs: []Record{does("nap#0", "", func(r *Record) { r.Kind, r.Seq = KindSleep, 1 }), card()}},
		"unknown":                           {recs: []Record{first, card(func(r *Record) { r.Status, r.Definite = StatusFailed, false })}, want: "card#0"},
		"declined":                          {recs: []Record{first, card(func(r *Record) { r.Status = StatusFailed })}},
		"with no effect":                    {recs: []Record{first, card(noEffect)}},
		"given back by a no":                {recs: []Record{first, card(), does("back#0", "kid/back", keyed, undoes("card#0"), definite, func(r *Record) { r.Status, r.Seq = StatusFailed, 3 })}, want: "card#0"},
		"without a key":                     {recs: []Record{first, card(func(r *Record) { r.Keyed = false })}},
		"in a later generation":             {recs: []Record{card()}, past: []Stretch{{Instance: "kid1", Generation: 1, Attempt: 1, Continued: true}}, want: "g2/card#0"},
		"in the body of a later generation": {past: []Stretch{{Instance: "kid1", Generation: 1, Attempt: 1, Continued: true, Called: true, Records: []Record{first}}}, body: BodyUnknown, want: "the body of generation 2"},
	} {
		kid := View{Run: "kid", Instance: "kid", Status: RunFailed, Attempt: 1, Generation: 1 + len(c.past), Records: c.recs, Past: c.past, BodyEnd: c.body, BodyKeyed: c.body != ""}
		p, read := paidBy(kid, 0)
		plan, err := PlanReset(p, ResetRequest{From: "pay#0"}, read)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := ""
		for _, n := range plan.Notes {
			if s, ok := strings.CutPrefix(n, "child pay#0: a call before "); ok {
				got, _, _ = strings.Cut(s, " runs again and may answer otherwise")
			}
		}
		if got != c.want {
			t.Errorf("%s: it names %q, want %q (%q)", name, got, c.want, plan.Notes)
		}
	}
}

// The page of a Spawn's parent tells once of an item that only the older list
// had, and never of one of this list, though it waits for an old run to stop.
func TestThePageTellsOfOldItemsOnce(t *testing.T) {
	w := newWorld(t, shape{"spawn", 3, false, false})
	item := func(i int, name string) BeginRequest {
		r, p := w.req, *w.req.Parent
		p.Index, p.Identity = i, "i/c~h"+name+"000000#0"
		r.Run, r.Key, r.Parent = RunID(name), p.Identity, &p
		return r
	}
	for i, name := range []string{"aaaa", "bbbb", "cccc"} {
		w.create(item(i, name))
	}
	acts := func(id RunID) Lease {
		l := w.work(id)
		w.no(w.st.Put(bg, id, l, Record{Key: "card#0", ID: "card", Kind: KindDo, Keyed: true, Request: string(id) + "/card", Status: StatusDone, Definite: true, Attempt: 1}))
		return l
	}
	l := acts("aaaa")
	w.settle("aaaa", l, Settlement{Status: RunDone, Output: []byte(`1`), Codec: JSONCodec})
	busy := map[RunID]Lease{"bbbb": acts("bbbb"), "cccc": acts("cccc")} // both still run when the list changes
	w.resetParent()
	told := func() (out []string) {
		for _, e := range w.runs["p"].Page {
			if s := string(e.Output); strings.Contains(s, "another list") {
				out = append(out, s)
			}
		}
		return out
	}
	list := func(names ...string) {
		for i, name := range names {
			w.create(item(i, name))
		}
	}
	list("bbbb", "dddd", "cccc") // the last one waits, so the list is not whole yet
	if s := told(); len(s) != 0 {
		t.Fatalf("told while the last item waits: %q", s)
	}
	w.settle("cccc", busy["cccc"], Settlement{Status: RunCancelled})
	list("bbbb", "dddd", "cccc") // bbbb still waits, and is in the list
	list("bbbb", "dddd", "cccc")
	w.settle("bbbb", busy["bbbb"], Settlement{Status: RunCancelled})
	list("bbbb", "dddd", "cccc")
	s := told()
	if len(s) != 1 || !strings.Contains(s[0], "c#0 was made with another list than in attempt 1") || !strings.Contains(s[0], "(child aaaa): card#0 stands") {
		t.Fatalf("told %q", s)
	}
	for _, other := range []string{"bbbb", "cccc", "dddd"} {
		if strings.Contains(s[0], fmt.Sprintf("(child %s)", other)) {
			t.Errorf("%s is in the new list: %q", other, s[0])
		}
	}
}

// The list may start in any order, and an item may be refused before it has a
// run: the page tells when the last of them has started, not before.
func TestThePageTellsWhenTheListIsWhole(t *testing.T) {
	for name, order := range map[string][]int{"in order": {0, 1, 2}, "the last item first": {2, 0, 1}, "the refused one last": {2, 1, 0}} {
		w := newWorld(t, shape{"spawn", 3, false, false})
		item := func(i int, name string) BeginRequest {
			r, p := w.req, *w.req.Parent
			p.Index, p.Identity = i, "i/c~h"+name+"000000#0"
			r.Run, r.Key, r.Parent = RunID(name), p.Identity, &p
			return r
		}
		for i, id := range []string{"aaaa", "bbbb", "cccc"} {
			w.create(item(i, id))
			l := w.work(RunID(id))
			w.no(w.st.Put(bg, RunID(id), l, Record{Key: "card#0", ID: "card", Kind: KindDo, Keyed: true, Request: id + "/card", Status: StatusDone, Definite: true, Attempt: 1}))
			w.settle(RunID(id), l, Settlement{Status: RunDone, Output: []byte(`1`), Codec: JSONCodec})
		}
		w.resetParent()
		next := []BeginRequest{item(0, "dddd"), item(1, "bbbb"), item(2, "cccc")}
		next[0].Refused = &SavedError{Msg: "not today"}
		var told []string
		for n, i := range slices.Concat(order, order) { // and a pass that makes the call again
			w.create(next[i])
			told = nil
			for _, e := range w.runs["p"].Page {
				if s := string(e.Output); strings.Contains(s, "another list") {
					told = append(told, s)
				}
			}
			if want := min(n/2, 1); len(told) != want {
				t.Fatalf("%s: after %d starts it told %d times, want %d: %q", name, n+1, len(told), want, told)
			}
		}
		if !strings.Contains(told[0], "(child aaaa): card#0 stands") || strings.Contains(told[0], "(child bbbb)") || strings.Contains(told[0], "(child cccc)") {
			t.Errorf("%s: told %q", name, told)
		}
	}
}
