package journal

import (
	"testing"
	"time"
)

// What a child told at its end is old once it was reset alone, after its parent had gone on.
// The line of a pruned generation goes by what the child did by now.
func TestAPruneAsksTheChildrenAndNotTheirWord(t *testing.T) {
	noon := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	refused := func(r *Record) { r.Status, r.NoEffect, r.NothingLeft = StatusFailed, true, true }
	more := does("more#0", "k/more", keyed)
	charge, refund := does("charge#0", "k/charge", keyed), does("refund#0", "k/refund", keyed, undoes("charge#0"))
	worked := func(at time.Time) func(*Record) { return func(r *Record) { r.Started = at } }
	for name, c := range map[string]struct {
		call  func(*Record) // what the parent knows of the call of the child
		link  string        // what that call is to give back
		more  []Record      // other calls of the parent
		did   []Record      // what the child did by now
		gone  bool
		alone bool // the child was started again alone since the parent heard of it
		isOld bool // the child worked on after the refund that the parent made
		want  PrunedStretch
	}{
		"it did nothing":  {call: refused, want: PrunedStretch{NothingLeft: true}},
		"it charged":      {call: refused, did: []Record{charge}, want: PrunedStretch{Stood: true, Doubt: true}},
		"it gave it back": {call: refused, did: []Record{charge, refund}, want: PrunedStretch{NothingLeft: true}},
		"it is gone":      {call: refused, gone: true, want: PrunedStretch{Stood: true, Doubt: true}},
		"its refund went out": {call: refused, link: "sold#0", did: []Record{charge}, more: []Record{does("sold#0", "i/sold", keyed)},
			want: PrunedStretch{Stood: true, Doubt: true, GaveBack: true}},
		"the parent gave it back": {call: func(*Record) {}, did: []Record{charge},
			more: []Record{does("back#0", "i/back", keyed, undoes("pay#0"), worked(noon.Add(-time.Minute)))},
			want: PrunedStretch{Stood: true, NothingLeft: true, SureIfDone: true, GaveBack: true}},
		"the parent gave it back, and then it charged": {call: func(*Record) {}, did: []Record{charge}, isOld: true,
			more: []Record{does("back#0", "i/back", keyed, undoes("pay#0"), worked(noon.Add(-time.Minute)))},
			want: PrunedStretch{Stood: true, Doubt: true, GaveBack: true}},
		"it was started again, and did nothing": {call: refused, alone: true, want: PrunedStretch{NothingLeft: true}},
		"it was started again, and charged": {call: refused, alone: true, did: []Record{charge},
			want: PrunedStretch{Stood: true, Doubt: true}},
		"it was started again, and gave it back": {call: refused, alone: true, did: []Record{charge, refund},
			want: PrunedStretch{NothingLeft: true}},
		"it was a refund, and took itself back": {call: func(*Record) {}, link: "sold#0", alone: true, did: []Record{charge, refund},
			more: []Record{does("sold#0", "i/sold", keyed)}, want: PrunedStretch{Stood: true, Doubt: true, GaveBack: true}},
		"it told all that it left": {call: func(*Record) {}, did: []Record{charge}, want: PrunedStretch{Stood: true, SureIfDone: true}},
		"it told all that it left, and then did more": {call: func(*Record) {}, did: []Record{charge, more}, alone: true,
			want: PrunedStretch{Stood: true, Doubt: true}},
	} {
		t.Run(name, func(t *testing.T) {
			kid := &RunState{}
			kid.Run, kid.Status, kid.Instance, kid.Generation, kid.Attempt = "k", RunDone, "k", 1, 1
			kid.LastPass = noon.Add(-time.Hour)
			if c.isOld {
				kid.LastPass = noon
			}
			kid.Calls = map[string]*Stored{}
			for _, r := range c.did {
				r.Started = kid.LastPass
				kid.Calls[r.Key] = &Stored{Record: r}
			}
			st := &RunState{}
			st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "r", RunWaiting, 1, "j", 2
			records := []*Stored{{Record: does("pay#0", "kid", kind(KindCall), undoes(c.link), c.call)}}
			for _, r := range c.more {
				records = append(records, &Stored{Record: r})
			}
			links := []ChildLink{{Run: "k", Record: "pay#0", Identity: "kid", WentOn: c.alone}}
			st.Past = []*PastState{{Instance: "i", Generation: 1, Attempt: 1, Records: records, Children: links,
				Offerable: true, Called: true, Ended: noon.Add(-time.Minute)}}
			_, err := PruneOld(st, noon, Below{
				Final:    func([]RunID) (bool, error) { return true, nil },
				GaveBack: func([]RunID) (bool, error) { return false, nil },
				Open: func([]RunID) (func(RunID) (*RunState, error), error) {
					return func(RunID) (*RunState, error) {
						if c.gone {
							return nil, nil
						}
						return kid, nil
					}, nil
				},
			})
			if err != nil || st.Past[0].Pruned == nil {
				t.Fatalf("setting: the generation is not pruned: %v", err)
			}
			c.want.Children, c.want.Instance = 1, "i"
			if got := *st.Past[0].Pruned; got != c.want {
				t.Errorf("the line says %+v, want %+v", got, c.want)
			}
		})
	}
}

// A child may hang on two calls, one of each kind, when the code changed between two attempts.
func TestAChildThatIsARefundForOneCallKeepsItsMark(t *testing.T) {
	plain, back := does("pay#0", "kid", kind(KindCall)), does("pay#0", "kid", kind(KindCall), undoes("sold#0"))
	for name, c := range map[string]struct {
		older, newest Record
		identity      string // under which the older call asked for the child
		isKept        bool
	}{
		"neither is a refund":               {plain, plain, "kid", false},
		"the older one is":                  {back, plain, "kid", true},
		"the older one is, by another name": {back, plain, "other", true},
		"the newest one is":                 {plain, back, "kid", true},
	} {
		t.Run(name, func(t *testing.T) {
			v := view(c.newest)
			v.Attempt = 2
			v.Children = []ChildLink{{Run: "k", Record: "pay#0", Identity: "kid", WentOn: true}}
			v.Past = []Stretch{{Instance: v.Instance, Generation: v.Generation, Attempt: 1, Records: []Record{c.older},
				Children: []ChildLink{{Run: "k", Record: "pay#0", Identity: c.identity, WentOn: true}}}}
			told := v.asTold(func(Stretch) {})
			for _, l := range []ChildLink{told.Children[0], told.Past[0].Children[0]} {
				if l.WentOn != c.isKept {
					t.Errorf("the mark is kept: %v, want %v", l.WentOn, c.isKept)
				}
			}
			if !v.Children[0].WentOn || !v.Past[0].Children[0].WentOn {
				t.Error("the view that was read has lost its mark")
			}
		})
	}
}
