package journal

import (
	"strings"
	"testing"
	"time"
)

// refused is what a run says when a call was refused for good, after what is in st.
func refused(st *RunState) SavedError {
	st.Err = &SavedError{Msg: "no courier", Code: codePermanent}
	st.sayWhatIsLeft()
	return *st.Err
}

// Generation 1 charged, and gave the charge back or not. A prune takes away what can be
// read of it, and not what became of it: the run says the same before and after.
func TestAPruneKeepsWhetherSomethingWasLeft(t *testing.T) {
	old := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for name, back := range map[string]bool{"given back": true, "not given back": false} {
		records := []*Stored{{Rev: 1, Record: does("charge#0", "i/charge", keyed)}}
		if back {
			records = append(records, &Stored{Rev: 2, Record: does("refund#0", "i/refund", keyed, undoes("charge#0"))})
		}
		st := &RunState{}
		st.Run, st.Status, st.Attempt = "r", RunWaiting, 1
		st.FirstInstance, st.Instance, st.Generation = "i", "j", 2
		st.Past = []*PastState{{Instance: "i", Generation: 1, Attempt: 1, Records: records, Offerable: true, Called: true, Ended: old}}
		says := func(when string) {
			t.Helper()
			if got := refused(st); (got.Code == codePermanent) != back {
				t.Errorf("%s, %s the prune: %+v", name, when, got)
			}
		}
		says("before")
		none := func([]RunID) (bool, error) { return false, nil }
		if out, err := PruneOld(st, old.Add(time.Hour), Below{Final: none, GaveBack: none}); err != nil || len(out.Instances) != 1 {
			t.Fatalf("%s: pruned %+v, %v", name, out, err)
		}
		says("after")
	}
}

// A Call whose Timeout passed never told what its child did. The child may have gone on
// after the refund, so nobody can say that all of it was given back.
func TestARefundOfACallNobodyHeardOfMayBeTooEarly(t *testing.T) {
	for name, heard := range map[string]bool{"it told that it failed": true, "its Timeout passed": false} {
		call := does("pay#0", "kid", kind(KindCall), func(r *Record) {
			r.Status, r.Definite, r.Err = StatusFailed, false, &SavedError{Msg: "failed"}
			if heard {
				r.Err.End = &ChildEnd{Status: RunFailed}
			}
		})
		st := &RunState{}
		st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "r", RunFailed, 1, "i", 1
		st.Calls = map[string]*Stored{"pay#0": {Record: call}, "refund#0": {Record: does("refund#0", "i/refund", undoes("pay#0"))}}
		if got := refused(st); (got.Code == codePermanent) != heard || !heard && !strings.Contains(got.Msg, "not given back: pay#0") {
			t.Errorf("%s: %+v", name, got)
		}
	}
}
