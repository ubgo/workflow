package journal

import "time"

// A body that did its work outside any saved call leaves a trace in the
// history: the key it ran under and how it ended, kept with the stretch its
// attempt or generation became.

// BodyEnd is how a body that ran ended.
type BodyEnd string

const (
	BodyDone    BodyEnd = "done"    // the attempt ended done, or the generation continued: nothing settles it
	BodyNo      BodyEnd = "no"      // a definite no
	BodyUnknown BodyEnd = "unknown" // it may have done its work
)

// bodyOutcome is the body of the run's current stretch: its key and how it ended,
// "" when no worker began it.
func (st *RunState) bodyOutcome() (key string, end BodyEnd) {
	if st.BodyStarted.IsZero() {
		return "", ""
	}
	key = WithDecline(BodyKey(st.Instance), st.Declines[BodyKey(st.Instance)])
	switch {
	case st.Status == RunDone:
		return key, BodyDone
	case st.hasBodyDeclined():
		return key, BodyNo
	}
	return key, BodyUnknown
}

// hasBodyDeclined reports whether a plain job's body ended on a definite no that
// settles every try of it.
func (st *RunState) hasBodyDeclined() bool { return st.BodyDefinite && !st.BodyUnsure }

// hasOpenBodyKey reports whether an earlier try of a plain job's body sent, or may
// have sent, its key and got no definite answer: only a try that reads the key again
// can settle it.
func (st *RunState) hasOpenBodyKey() bool {
	return st.BodyCut || st.BodyKeyed && !st.BodyDefinite
}

// isBodyKeyDeclined reports whether the key of the stretch's body got a definite no.
// A body that never read its key asked for nothing under it, so its no settles no
// other try and gives the body no new key.
func (s Stretch) isBodyKeyDeclined() bool { return s.BodyEnd == BodyNo && s.BodyKeyed }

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
// body did in it, nor whether it read its key. now is the time the write came with.
func (st *RunState) noteDeadPass(tx Tx, now time.Time) error {
	over, err := passEnd(tx, now) // it may have acted until now
	if err != nil {
		return err
	}
	st.LastPass = over
	if st.isPlainJob() {
		st.BodyUnsure, st.BodyCut = true, true
	}
	return nil
}
