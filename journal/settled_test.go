package journal

import (
	"slices"
	"strings"
	"testing"
)

// saysItStands are the readers that tell a flow, a parent or an operator that something of
// an older attempt stands, or may. gates/prunedlines_test.go has the list of all.
var saysItStands = map[string]func(*RunState) bool{
	"flow":        func(st *RunState) bool { return len(st.stood()) > 0 },
	"flow-pruned": (*RunState).mayHaveStoodPruned,
	"end":         func(st *RunState) bool { v := st.view(); return len(v.left(v.Stands())) > 0 },
	"unknown":     func(st *RunState) bool { return len((&planner{view: st.view()}).unknownBefore()) > 0 },
	"notes": func(st *RunState) bool {
		return len(st.view().notesOnOlder(map[string]bool{}, func(Stand) bool { return false })) > 0
	},
}

// What settles the work of an older attempt settles it for every reader, and what does not
// is passed over by none of those it is for. A refund is itself work that stands, for the
// flow and the notes.
func TestEveryReaderKnowsWhatSettlesACall(t *testing.T) {
	call := func(change ...func(*Record)) Record {
		return does("pay#0", "kid", append([]func(*Record){kind(KindCall), func(r *Record) { r.Request = "i/pay" }}, change...)...)
	}
	emptied := func(r *Record) { r.NothingLeft = true }
	lost := func(r *Record) { r.Status, r.Definite = StatusFailed, false }
	open := func(r *Record) { lost(r); r.KeyUse = KeyOpen }
	partial := func(r *Record) {
		lost(r)
		r.Err = &SavedError{Msg: "no parcel", Code: CodePartial, End: &ChildEnd{Status: RunFailed, NothingLeft: r.NothingLeft}}
	}
	second := func(r *Record) { r.Attempt = 2 }
	charge := func(change ...func(*Record)) Record { return does("bank#0", "i/bank", append(change, keyed)...) }
	for name, c := range map[string]struct {
		older  []Record
		now    []Record
		pruned *PrunedStretch
		want   string
	}{
		"a charge":                               {older: []Record{charge()}, want: "end flow notes"},
		"a charge without an answer":             {older: []Record{charge(open)}, want: "end flow notes unknown"},
		"given back by a link":                   {older: []Record{charge(), does("back#0", "i/back", keyed, undoes("bank#0"))}, want: "flow notes"},
		"an action that changes nothing":         {older: []Record{charge(func(r *Record) { r.NoEffect = true })}},
		"declined later under its key":           {older: []Record{charge(open)}, now: []Record{charge(second, func(r *Record) { r.Status = StatusFailed })}},
		"a child that is done":                   {older: []Record{call()}, want: "end flow notes"},
		"a child that failed and left something": {older: []Record{call(partial)}, want: "end flow notes unknown"},
		"a child that is done and left nothing":  {older: []Record{call(emptied)}},
		"a child that failed and left nothing":   {older: []Record{call(emptied, partial)}},
		"a child that left nothing in the end":   {older: []Record{call()}, now: []Record{call(second, emptied)}},
		"a pruned attempt":                       {pruned: &PrunedStretch{Stood: true}, want: "end flow-pruned notes unknown"},
		"a pruned attempt that left nothing":     {pruned: &PrunedStretch{Stood: true, NothingLeft: true}},
		"a pruned attempt that did nothing":      {pruned: &PrunedStretch{}},
	} {
		links := func(records []Record) (out []ChildLink) {
			for _, r := range records {
				if r.Kind == KindCall {
					out = append(out, ChildLink{Run: "k", Record: r.Key})
				}
			}
			return out
		}
		st := &RunState{}
		st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "r", RunFailed, 2, "i", 1
		st.Calls, st.Children = map[string]*Stored{}, links(c.now)
		for _, r := range c.now {
			st.Calls[r.Key] = &Stored{Record: r}
		}
		past := &PastState{Instance: "i", Generation: 1, Attempt: 1, Children: links(c.older), Pruned: c.pruned}
		if c.pruned != nil {
			past.Instance = ""
		}
		for _, r := range c.older {
			past.Records = append(past.Records, &Stored{Record: r})
		}
		st.Past = []*PastState{past}
		var says []string
		for reader, stands := range saysItStands {
			if stands(st) {
				says = append(says, reader)
			}
		}
		slices.Sort(says)
		if got := strings.Join(says, " "); got != c.want {
			t.Errorf("%s: it stands for %q, want %q", name, got, c.want)
		}
	}
}
