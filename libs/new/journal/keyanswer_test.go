package journal

import (
	"slices"
	"testing"
)

// TestWhichNoAnswersWhichKey walks every pair of an older try of a charge and the no that a
// later attempt got for it. What the action promises may change between two attempts, so
// the one may have sent the key and the other not. All that reads the history has to say
// the same of a pair: the list of what stands, what a child owes, and whether the next
// attempt asks under the same key, in a plan and in a start again by a parent. A new key
// beside a charge that stands, or may, is a second charge.
func TestWhichNoAnswersWhichKey(t *testing.T) {
	const id = "i/charge~h0#0"
	use := func(u KeyUse) func(*Record) { return func(r *Record) { r.KeyUse = u } }
	unsure := func(r *Record) { r.Unsure = true }
	bank, other := func(r *Record) { r.Action = "bank" }, func(r *Record) { r.Action = "other.bank" }
	type change = []func(*Record)
	older := map[string]struct {
		status Status
		change change
		stands bool // it did something, or may have
		done   bool
		sent   bool // it sent the key, or may have
	}{
		"done, keyed":                         {StatusDone, change{keyed}, true, true, true},
		"no answer, keyed":                    {StatusFailed, change{keyed, use(KeyOpen)}, true, false, true},
		"a no, keyed":                         {StatusFailed, change{keyed, definite}, false, false, true},
		"done, no key":                        {StatusDone, nil, true, true, false},
		"no answer, its key was taken back":   {StatusFailed, change{unsure}, true, false, true},
		"done, only looked":                   {StatusDone, change{keyed, readOnly}, false, true, false},
		"done, by an action with no effect":   {StatusDone, change{noEffect}, false, true, false},
		"no answer, but it only looks":        {StatusFailed, change{keyed, readOnly}, false, false, false},
		"no answer, an action with no effect": {StatusFailed, change{noEffect}, false, false, false},
	}
	later := map[string]struct {
		change  change
		answers bool // the no came under the key
		same    bool // from the same action
	}{
		"keyed":                        {change{keyed}, true, true},
		"keyed, the key not read":      {change{keyed, use(KeyUnread)}, false, true},
		"no key":                       {nil, false, true},
		"keyed, but it only looks":     {change{keyed, readOnly}, false, true},
		"keyed, but it has no effect":  {change{keyed, noEffect}, false, true},
		"only looks":                   {change{readOnly}, false, true},
		"another action":               {change{keyed, other}, true, false},
		"another action with no key":   {change{other}, false, false},
		"another action, key not read": {change{keyed, use(KeyUnread), other}, false, false},
	}
	for was, o := range older {
		for now, l := range later {
			old := rec(1, "charge#0", o.status, append(change{bank}, o.change...)...)
			no := rec(2, "charge#0", StatusFailed, append(change{bank, definite, attempt(2)}, l.change...)...)
			// Only an answer under the key, from the same action, settles what got none.
			settled := !o.done && old.Keyed && l.answers && l.same
			stands := o.stands && !settled
			// What is done and has no key stands, and no key can keep a second one off. The no of
			// the same action under its key speaks for the older try that may have sent it.
			held := stands && o.sent && (o.done || old.Keyed || !l.answers || !l.same)

			v := view(no)
			v.Attempt, v.Past = 2, []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Called: true, Records: []Record{old}}}
			st := &RunState{}
			st.Run, st.Instance, st.Generation, st.Attempt = "r", "i", 1, 2
			st.Parent = &Parent{Run: "p", Undoing: true}
			st.Calls = map[string]*Stored{"charge#0": {Record: no}}
			st.Past = []*PastState{{Instance: "i", Generation: 1, Attempt: 1, Called: true, Records: []*Stored{{Record: old}}}}

			p, err := newPlanner(v, ResetRequest{From: "charge#0"}, nil)
			if err != nil {
				t.Fatalf("%s, then a no (%s): %v", was, now, err)
			}
			for reader, c := range map[string]struct{ got, want bool }{
				"the list of what stands has it":        {len(v.Stands()) > 0, stands},
				"a child owes it":                       {len(st.owed()) > 0, stands},
				"a plan keeps the key":                  {!p.raise[id], held},
				"a plan has a line on the kept key":     {len(p.held) > 0, held},
				"a start again by a parent keeps a key": {!slices.Contains(st.declined(false), id), held},
			} {
				if c.got != c.want {
					t.Errorf("%s, then a no (%s): %s: %v, want %v", was, now, reader, c.got, c.want)
				}
			}
		}
	}
}

// A line on a key that is kept says why the no was no answer to it: who reads it has to
// know whom to ask.
func TestTheLineOfAKeptKeySaysWhy(t *testing.T) {
	for name, c := range map[string]struct {
		was  Record
		no   func(*Record)
		want string
	}{
		"no key": {rec(1, "charge#0", StatusDone, keyed), func(*Record) {},
			"charge#0 was done in attempt 1, and the no of attempt 2 came from an action that sends no key, so it keeps that key"},
		"no key, no answer": {rec(1, "charge#0", StatusFailed, keyed, func(r *Record) { r.KeyUse = KeyOpen }), func(*Record) {},
			"charge#0 got no answer in attempt 1, and the no of attempt 2 came from an action that sends no key, so it keeps that key: ask the provider whether it was done"},
		"it only looks": {rec(1, "charge#0", StatusDone, keyed), func(r *Record) { r.Keyed, r.ReadOnly = true, true },
			"charge#0 was done in attempt 1, and the no of attempt 2 came from an action that changes nothing, so it keeps that key"},
		"not read": {rec(1, "charge#0", StatusDone, keyed), func(r *Record) { r.Keyed, r.KeyUse = true, KeyUnread },
			"charge#0 was done in attempt 1, and the no of attempt 2 came before the action read its key, so it keeps that key"},
	} {
		v := view(rec(2, "charge#0", StatusFailed, definite, attempt(2), c.no))
		v.Attempt, v.Past = 2, []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Called: true, Records: []Record{c.was}}}
		if got := v.heldIn(v.stretches()[0])["i/charge~h0#0"].says(""); got != c.want {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}
