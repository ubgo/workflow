package journal

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// Nothing that stands, or may, is missing from the list in the error of a run, and the error is
// not permanent then. Each case is an order of events in which the run knows less than all.
func TestNothingThatMayStandIsMissingFromTheList(t *testing.T) {
	noon := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	empty := func(r *Record) { r.NothingLeft = true }
	charge := does("charge#0", "i1/charge", keyed, func(r *Record) { r.Status, r.Definite = StatusFailed, false })
	pay := func(change ...func(*Record)) Record {
		return does("pay#0", "", append([]func(*Record){kind(KindCall)}, change...)...)
	}
	kid := []ChildLink{{Run: "kid", Record: "pay#0", Identity: "pay"}}
	refund := does("refund#0", "back", keyed, undoes("pay#0"))
	const old = "what generation 1 did, whose history was deleted"
	for name, c := range map[string]struct {
		calls  []Record
		kids   []ChildLink
		pruned *PrunedStretch // in the place of an older generation
		old    []Record       // what an older generation did: it is pruned first
		wentOn bool           // the run below goes on alone before this one fails
		want   string         // "": nothing is left, and the error stays permanent
	}{
		"the setting: the run below left nothing": {calls: []Record{pay(empty)}, kids: kid},
		"the same, and it went on alone":          {calls: []Record{pay(empty)}, kids: kid, wentOn: true, want: "pay#0"},
		"it was given back, and went on alone":    {calls: []Record{pay(), refund}, kids: kid, wentOn: true, want: "pay#0"},
		"it failed with a clear no, and went on alone": {calls: []Record{pay(func(r *Record) {
			r.Status, r.NothingLeft, r.Err = StatusFailed, true, &SavedError{Msg: "no", Code: codePermanent, End: &ChildEnd{Status: RunFailed, NothingLeft: true}}
		})}, kids: kid, wentOn: true, want: "pay#0"},
		"the Timeout of the call passed": {calls: []Record{pay(func(r *Record) {
			r.Status, r.Definite, r.Err = StatusFailed, false, &SavedError{Msg: "too late", Code: codeTimeout}
		})}, kids: kid, want: "pay#0"},
		"it still works": {calls: []Record{pay(func(r *Record) { r.Status, r.Definite = StatusRunning, false })}, kids: kid, want: "pay#0"},
		"given back but for more than it names": {calls: []Record{pay(func(r *Record) {
			r.Untold, r.UntoldMore = []string{"a#0", "b#0", "c#0"}, 1
		}), refund}, want: "pay#0/a#0, pay#0/b#0, pay#0/c#0 and 1 more"},
		"the setting: a deleted history that left nothing":      {pruned: &PrunedStretch{Stood: true, NothingLeft: true, Children: 1}},
		"the same, and a run below went on alone":               {pruned: &PrunedStretch{Stood: true, NothingLeft: true, Children: 1}, wentOn: true, want: old},
		"a deleted history that only read, and the same":        {pruned: &PrunedStretch{NothingLeft: true, Children: 1}, wentOn: true, want: old},
		"a charge nobody knows of, and its history was deleted": {old: []Record{charge}, want: old},
	} {
		t.Run(name, func(t *testing.T) {
			st := &RunState{}
			st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "parcel", RunRunning, 1, "i", 1
			st.Parent, st.Children = &Parent{Run: "order", Identity: "parcel"}, slices.Clone(c.kids) // noteWentOn writes into them
			st.Calls = map[string]*Stored{}
			for i, r := range c.calls {
				r.Seq = int64(i + 1)
				st.Calls[r.Key] = &Stored{Record: r}
			}
			instance := "i"
			if c.pruned != nil || c.old != nil {
				st.Generation, instance = 2, "i1"
				p := &PastState{Generation: 1, Attempt: 1, Instance: instance, Offerable: true, Ended: noon.Add(-time.Hour), Pruned: c.pruned}
				for _, r := range c.old {
					p.Records = append(p.Records, &Stored{Record: r})
				}
				if p.Pruned != nil {
					p.Pruned.Instance = instance
				}
				st.Past = []*PastState{p}
			}
			if c.old != nil {
				none := func([]RunID) (bool, error) { return false, nil }
				if got, err := PruneOld(st, noon, Below{Final: none, GaveBack: none}); err != nil || len(got.Instances) != 1 {
					t.Fatalf("setting: pruned %+v, %v", got, err)
				}
			}
			if c.wentOn {
				st.noteWentOn("kid", instance, noon)
			}
			st.Status = RunFailed
			got := refused(st)
			if c.want == "" {
				if got.Code != codePermanent || strings.Contains(got.Msg, mayStand) || !st.childEnd().NothingLeft {
					t.Fatalf("setting: %+v", got)
				}
				return
			}
			if hasCode(got.Code, codePermanent) || !strings.HasSuffix(got.Msg, "; may still stand: "+c.want+whatHolds) {
				t.Errorf("the error is %+v, want it with %q and not permanent", got, c.want)
			}
			if st.childEnd().NothingLeft {
				t.Error("the run tells its caller that nothing is left")
			}
		})
	}
}

// A run that has ended learns that a run below it goes on alone. Its error was a clear no, which
// holds for none of the ends of a run any more, nor where the text quotes the same words already.
func TestAnEndedRunIsNoClearNoOnceARunBelowGoesOn(t *testing.T) {
	for name, c := range map[string]struct {
		status RunStatus
		msg    string
	}{
		"it failed": {RunFailed, "no courier"},
		"it was cancelled while its last try failed":                    {RunCancelled, "no courier"},
		"it failed, and quotes a run below that had learned of another": {RunFailed, "parcel#0: no courier" + wentOnBelow},
	} {
		t.Run(name, func(t *testing.T) {
			st := &RunState{}
			st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "order", c.status, 1, "i", 1
			st.Err = &SavedError{Msg: c.msg, Code: codePermanent}
			st.Calls = map[string]*Stored{"pay#0": {Record: does("pay#0", "", kind(KindCall), func(r *Record) { r.NothingLeft = true })}}
			st.Children = []ChildLink{{Run: "kid", Record: "pay#0", Identity: "pay"}}
			st.noteWentOn("kid", "i", time.Time{})
			if hasCode(st.Err.Code, codePermanent) || !strings.Contains(st.Err.Msg, "undo.Plan") {
				t.Errorf("a run below may have paid since, and the error is %+v", *st.Err)
			}
		})
	}
}
