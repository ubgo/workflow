package journal

import "testing"

// What is not known to be back is on the list: in the run's own error, and in that of the run
// above, which hears only that something may stand. Neither is permanent then.
func TestWhatIsNotKnownToBeBackIsOnTheList(t *testing.T) {
	pay, refund := does("pay#0", "", kind(KindCall)), does("refund#0", "back", keyed, undoes("pay#0"))
	for name, c := range map[string]struct {
		calls  []Record
		wentOn bool
		pruned *PrunedStretch
		want   string
	}{
		"the run below sent an end that says nothing of what it left": {calls: []Record{pay}, want: "pay#0"},
		"the Timeout of the call passed, and nobody heard of the run below": {
			calls: []Record{does("pay#0", "", kind(KindCall), func(r *Record) {
				r.Status, r.Definite, r.Err = StatusFailed, false, &SavedError{Msg: "too late", Code: codeTimeout}
			})}, want: "pay#0"},
		"the same, and the call was given back": {
			calls: []Record{does("pay#0", "", kind(KindCall), func(r *Record) {
				r.Status, r.Definite, r.Err = StatusFailed, false, &SavedError{Msg: "too late", Code: codeTimeout}
			}), refund}, want: "pay#0"},
		"the run below still works": {calls: []Record{does("pay#0", "", kind(KindCall), func(r *Record) { r.Status = StatusRunning })}, want: "pay#0"},
		"the run below told that nothing is left, and was started again alone since": {
			calls: []Record{does("pay#0", "", kind(KindCall), func(r *Record) { r.NothingLeft = true })}, wentOn: true, want: "pay#0"},
		"the same, and the generation with the call was deleted": {
			pruned: &PrunedStretch{NothingLeft: true, Children: 1, Instance: "i0"}, wentOn: true, want: "what generation 1 did, whose history was deleted"},
		"a deleted generation whose line says only that it did something": {
			pruned: &PrunedStretch{Stood: true, Instance: "i0"}, want: "what generation 1 did, whose history was deleted"},
		"the call was given back but for a part, with more things than names": {
			calls: []Record{does("pay#0", "", kind(KindCall), func(r *Record) { r.Untold, r.UntoldMore = []string{"a#0", "b#0", "c#0"}, 1 }), refund},
			want:  "pay#0/a#0, pay#0/b#0, pay#0/c#0 and 1 more"},
		"nobody knows whether the charge was made": {
			calls: []Record{does("charge#0", "i/charge", keyed, func(r *Record) { r.Status, r.Definite = StatusFailed, false })}, want: "charge#0"},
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
			st.Status = RunFailed
			if own := refused(st); own.Msg != "no courier; "+mayStand+c.want+whatHolds || own.Code == codePermanent {
				t.Errorf("the run itself ends with %q, code %q, want %q on its list", own.Msg, own.Code, c.want)
			}

			order := &RunState{}
			order.Run, order.Status, order.Attempt, order.Instance, order.Generation = "order", RunFailed, 1, "o", 1
			order.Calls = map[string]*Stored{"parcel#0": {Record: does("parcel#0", "parcel", kind(KindCall), func(r *Record) { r.NothingLeft = end.NothingLeft })}}
			if up := refused(order); up.Msg != "no courier; "+mayStand+"parcel#0"+whatHolds || up.Code == codePermanent {
				t.Errorf("the run above ends with %q, code %q", up.Msg, up.Code)
			}
		})
	}
}
