package journal

import "testing"

// View says that a job's body read its key: without it a plan would warn of a
// repeat that its provider matches.
func TestAKeyedJobIsNoRepeatWithoutAKey(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		w := newWorld(t, shapes[0])
		w.create(w.req)
		w.settle("k", w.work("k"), Settlement{Status: RunDone, Output: []byte(`1`), Codec: JSONCodec, BodyKeyed: keyed, BodyUnsure: false})
		w.settle("p", w.lease, Settlement{Status: RunWaiting})
		v, err := w.st.View(bg, "p")
		w.no(err)
		p, err := PlanReset(v, ResetRequest{From: "c#0", Now: w.now}, func(id RunID) (View, error) { return w.st.View(bg, id) })
		w.no(err)
		if told := len(p.Notes) > 0; told == keyed {
			t.Errorf("it read its key %v: notes %q", keyed, p.Notes)
		}
	}
}
