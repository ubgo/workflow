package journal

import (
	"strings"
	"testing"
)

// What a run does not know for sure it does not tell as a thing that stands: the error of the
// run above would name it flatly, and a person would give it back once more by hand. The run's
// own error, had it failed, and that of the run above have the same doubt.
func TestARunTellsNoDoubtAsAThingThatStands(t *testing.T) {
	pay := does("pay#0", "", kind(KindCall), func(r *Record) { r.Left = LeftStands })
	maybe := " (it may have been given back)"
	for name, c := range map[string]struct {
		calls  []Record
		wentOn bool
		pruned *PrunedStretch
		want   LeftState
	}{
		"the setting: the run below told that it stands": {calls: []Record{pay}, want: LeftStands},
		"the Timeout of the call passed, and nobody heard what the run below gave back": {
			calls: []Record{does("pay#0", "", kind(KindCall), func(r *Record) {
				r.Status, r.Definite, r.Err = StatusFailed, false, &SavedError{Msg: "too late", Code: codeTimeout}
			})}, want: LeftDoubt},
		"the run below was started again alone since, and may have given it back": {
			calls: []Record{pay}, wentOn: true, want: LeftDoubt},
		"the same, and the generation with the call was deleted": {
			pruned: &PrunedStretch{Stood: true, Children: 1, Instance: "i0"}, wentOn: true, want: LeftDoubt},
		"the call was given back, and the one thing that stands below is not among the three names": {
			calls: []Record{
				does("pay#0", "", kind(KindCall), func(r *Record) {
					r.Untold, r.UntoldMore, r.Left = []string{"a#0" + maybe, "b#0" + maybe, "c#0" + maybe}, 1, LeftPart
				}),
				does("refund#0", "back", keyed, undoes("pay#0")),
			}, want: LeftPart},
		"nobody knows whether the charge was made, and no refund was": {
			calls: []Record{does("charge#0", "i/charge", keyed, func(r *Record) { r.Status, r.Definite = StatusFailed, false })}, want: LeftUnknown},
		"the run below told that nobody knows of its charge": {
			calls: []Record{does("pay#0", "", kind(KindCall), func(r *Record) { r.Left = LeftUnknown })}, want: LeftUnknown},
		"the call was given back, and nobody knows of the one thing that the refund does not speak for": {
			calls: []Record{
				does("pay#0", "", kind(KindCall), func(r *Record) { r.Untold, r.Left = []string{"a#0" + nobodyKnows}, LeftSome }),
				does("refund#0", "back", keyed, undoes("pay#0")),
			}, want: LeftUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			st := &RunState{}
			st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "parcel", RunDone, 1, "i", 1
			st.Parent = &Parent{Run: "order", Identity: "parcel"}
			st.Calls = map[string]*Stored{}
			for i, r := range c.calls {
				r.Seq = int64(i + 1)
				st.Calls[r.Key] = &Stored{Record: r}
			}
			instance := "i"
			if c.pruned != nil {
				st.Generation, instance = 2, c.pruned.Instance
				st.Past = []*PastState{{Generation: 1, Attempt: 1, Instance: instance, Offerable: true, Pruned: c.pruned}}
			} else {
				st.Children = []ChildLink{{Run: "kid", Record: "pay#0", Identity: "pay"}}
			}
			if c.wentOn {
				st.noteWentOn("kid", instance, st.Ended)
			}
			end := st.childEnd()
			if end.NoEffect || end.NothingLeft {
				t.Fatalf("setting: the run tells that nothing is left: %+v", end)
			}
			if end.Left != c.want {
				t.Errorf("the run tells %q of what it left, want %q", end.Left, c.want)
			}

			st.Status = RunFailed
			if own := refused(st).Msg; (strings.Contains(own, "may have been given back)") || strings.Contains(own, "nobody knows")) != (c.want != LeftStands) {
				t.Errorf("the run itself ends with %q, and tells %q", own, c.want)
			}

			order := &RunState{}
			order.Run, order.Status, order.Attempt, order.Instance, order.Generation = "order", RunFailed, 1, "o", 1
			order.Calls = map[string]*Stored{"parcel#0": {Record: does("parcel#0", "parcel", kind(KindCall), func(r *Record) { r.Left = end.Left })}}
			msg := refused(order).Msg
			if isFlatly := strings.HasSuffix(msg, "; not given back: parcel#0"); isFlatly != (c.want == LeftStands) {
				t.Errorf("the run above ends with %q", msg)
			}
		})
	}
}
