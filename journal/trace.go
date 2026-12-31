package journal

import "time"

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

// bodyOutcome is the body of the run's current stretch: its key and how it ended,
// "" when no worker began it. going says the generation continues.
func (st *RunState) bodyOutcome(going bool) (key string, end BodyEnd) {
	if st.BodyStarted.IsZero() {
		return "", ""
	}
	key = WithDecline(BodyKey(st.Instance), st.Declines[BodyKey(st.Instance)])
	switch {
	case going || st.Status == RunDone:
		return key, BodyDone
	case st.hasBodyDeclined():
		return key, BodyNo
	}
	return key, BodyUnknown
}

// hasBodyDeclined reports whether a plain job's body ended on a definite no that
// settles every try of it.
func (st *RunState) hasBodyDeclined() bool { return st.BodyDefinite && !st.BodyUnsure }

// hasCalls reports whether the current stretch saved a record that runs or
// waits, so its body was no plain job's.
func (st *RunState) hasCalls() bool { return !st.isPlainJob() }

// Trace is how a stretch's body ended when its work is in no saved call: ""
// when it saved one, or never ran.
func (s Stretch) Trace() BodyEnd {
	if s.Called {
		return ""
	}
	return s.BodyEnd
}

// noteDeadPass notes a pass whose worker died: nobody knows what a plain job's
// body did in it, nor whether it read its key.
func (st *RunState) noteDeadPass(now time.Time) {
	st.LastPass = now // it may have acted until now
	if st.isPlainJob() {
		st.BodyUnsure, st.BodyCut = true, true
	}
}
