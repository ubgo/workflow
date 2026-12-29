package journal

import "slices"

// A body that did its work outside any saved call leaves a trace in the
// history (design 4.7, "What may stand"): the key it ran under and how it
// ended, kept with the stretch its attempt or generation became.

// BodyEnd is how a body that ran ended.
type BodyEnd string

const (
	BodyDone    BodyEnd = "done"    // the attempt ended done, or the generation continued: nothing settles it
	BodyNo      BodyEnd = "no"      // a definite no
	BodyUnknown BodyEnd = "unknown" // it may have done its work
)

// ran is the body of the run's current stretch: its key and how it ended, ""
// when no worker began it. going says the generation continues.
func (st *RunState) ran(going bool) (key string, end BodyEnd) {
	if st.BodyStarted.IsZero() {
		return "", ""
	}
	key = WithDecline(BodyKey(st.Instance), st.Declines[BodyKey(st.Instance)])
	switch {
	case going || st.Status == RunDone:
		return key, BodyDone
	case st.BodyDefinite:
		return key, BodyNo
	}
	return key, BodyUnknown
}

// called reports whether the current stretch saved a record that runs or
// waits, so its body was no plain job's.
func (st *RunState) called() bool { return !st.plainJob() }

// Trace is how a stretch's body ended when its work is in no saved call: ""
// when it saved one, or never ran.
func (s Stretch) Trace() BodyEnd {
	if s.Called {
		return ""
	}
	return s.BodyEnd
}

// tracesStand reports whether an earlier body's work stands or may. One that
// was done always does. One with no known outcome does unless it read its key
// and a later body said a definite no under that very key.
func (st *RunState) tracesStand() bool {
	no := map[string]bool{}
	if key, end := st.ran(false); end == BodyNo {
		no[key] = true
	}
	for _, p := range slices.Backward(st.Past) {
		if !p.Called && (p.BodyEnd == BodyDone || p.BodyEnd == BodyUnknown && !(p.BodyKeyed && no[p.BodyKey])) {
			return true
		}
		if p.BodyEnd == BodyNo {
			no[p.BodyKey] = true
		}
	}
	return false
}
