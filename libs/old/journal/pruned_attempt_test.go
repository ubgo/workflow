package journal

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// A child did something in its first generation, went on as new, and was started again by
// its parent. Whatever its first attempt says of that before the prune, the line that the
// prune leaves says as much, or more carefully: a no is not the whole truth, and a plan
// tells that something may stand.
func TestALineOfAnOlderAttemptIsNeverNothing(t *testing.T) {
	noon := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	charge := func(more ...func(*Record)) Record { return rec(1, "charge#0", StatusDone, append(more, keyed)...) }
	refund := func(s Status) Record { return rec(2, "refund#0", s, keyed, undoes("charge#0")) }
	lost := func(r *Record) { r.Status, r.Definite, r.KeyUse = StatusFailed, false, KeyOpen }
	for name, c := range map[string]struct {
		was   []Record
		stood bool // something of it stands, or may
	}{
		"done":                               {[]Record{charge()}, true},
		"no answer":                          {[]Record{charge(lost)}, true},
		"refused":                            {[]Record{rec(1, "charge#0", StatusFailed, keyed, definite)}, false},
		"only looked":                        {[]Record{charge(readOnly)}, false},
		"done and given back":                {[]Record{charge(), refund(StatusDone)}, false},
		"done, and the refund had no answer": {[]Record{charge(), refund(StatusFailed)}, true},
	} {
		t.Run(name, func(t *testing.T) {
			first := &PastState{Instance: "i", Generation: 1, Attempt: 1, Called: true, Offerable: true, Ended: noon.Add(-time.Hour)}
			for _, r := range c.was {
				first.Records = append(first.Records, &Stored{Record: r})
			}
			st := &RunState{}
			st.Run, st.Status, st.Instance, st.FirstInstance, st.Generation, st.Attempt = "r", RunWaiting, "i", "i", 1, 2
			st.Calls = map[string]*Stored{"ship#0": {Record: rec(9, "ship#0", StatusFailed, keyed, attempt(2))}}
			st.Past = []*PastState{first}
			if st.begun().StoodPruned {
				t.Error("setting: a pass is told of a pruned attempt while it is kept")
			}
			none := func([]RunID) (bool, error) { return false, nil }
			if _, err := PruneOld(st, noon, Below{Final: none, GaveBack: none}); err != nil || st.Past[0].Pruned == nil {
				t.Fatalf("setting: the generation is not pruned: %v", err)
			}
			if got := st.begun().StoodPruned; got != c.stood {
				t.Errorf("a pass is told that a pruned attempt may have done something: %v, want %v", got, c.stood)
			}
			v := st.view()
			v.Status = RunFailed
			p, err := PlanReset(v, ResetRequest{From: "ship#0"}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(strings.Join(p.Notes, "\n"), "generation 1 of attempt 1 was pruned, and something it did stands or may"); got != c.stood {
				t.Errorf("the plan says %q, want a note on the pruned attempt: %v", p.Notes, c.stood)
			}
			if got := slices.Contains(p.Unknown, "generation 1 of attempt 1, which was pruned"); got != c.stood {
				t.Errorf("unknown to the plan: %q, want the pruned attempt among them: %v", p.Unknown, c.stood)
			}
			st.Instance = "j" // the run started again, with another input: other keys under the same number
			if st.begun().StoodPruned {
				t.Error("a pass is told of a pruned attempt of another instance")
			}
			st.Generation = 2
			if st.begun().StoodPruned {
				t.Error("a pass of the next generation is told of an attempt of the first")
			}
		})
	}
}

// A mail with no key went out in attempt 2. Attempt 3 was refused at the same place, and
// gave the mail back. When attempt 1 may have sent one too, nobody knows which of the two
// that was, also after attempt 1 was pruned.
func TestWhichOfSeveralTriesAPrunedOneMayBe(t *testing.T) {
	mail := func(try int) Record { return rec(int64(try), "mail#0", StatusDone, attempt(try)) }
	line := func(stood bool) *Stretch {
		return &Stretch{Generation: 1, Attempt: 1, Pruned: &PrunedStretch{Stood: stood}}
	}
	for name, c := range map[string]struct {
		first *Stretch // attempt 1; nil: there was none
		sure  bool
	}{
		"there was no other try":                {nil, true},
		"attempt 1 sent one":                    {&Stretch{Instance: "i", Generation: 1, Attempt: 1, Called: true, Records: []Record{mail(1)}}, false},
		"attempt 1 was pruned":                  {line(true), false},
		"attempt 1 did nothing, and pruned":     {line(false), true},
		"attempt 1 of another start was pruned": {&Stretch{Generation: 1, Attempt: 1, Pruned: &PrunedStretch{Stood: true, Instance: "another"}}, true},
	} {
		v := view(rec(5, "mail#0", StatusFailed, definite, attempt(3)), rec(6, "sorry#0", StatusDone, attempt(3), undoes("mail#0")))
		second := Stretch{Instance: "i", Generation: 1, Attempt: 2, Called: true, Records: []Record{mail(2)}}
		v.Attempt = 3
		if c.first != nil {
			v.Past = append(v.Past, *c.first)
		}
		v.Past = append(v.Past, second)
		if got := v.isGivenBack(mail(2), second); got != c.sure {
			t.Errorf("%s: the mail of attempt 2 was given back for sure: %v, want %v", name, got, c.sure)
		}
	}
}

// A pass is told whether its whole run gives back what a run above it did.
func TestAPassIsToldThatItsRunGivesBack(t *testing.T) {
	for name, c := range map[string]struct {
		undoOf RunID
		parent *Parent
		want   bool
	}{
		"an undo":                    {undoOf: "r", want: true},
		"a child of a compensation":  {parent: &Parent{Undoing: true}, want: true},
		"a child":                    {parent: &Parent{}},
		"a run that no call started": {},
	} {
		var st RunState
		st.UndoOf, st.Parent = c.undoOf, c.parent
		if got := st.begun().GivesBack; got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}
