package journal

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
)

// ResetPoint is one call that a reset of a failed run may begin at (View.ResetPoints).
type ResetPoint struct {
	// From is for ResetRequest.From: the key of a call, or FromBody for a plain job.
	From string
	// KeepDone is for ResetRequest.KeepDone: a child of a Spawn failed, here or at a later
	// call, and with it the children that are done stay as they are.
	KeepDone bool
	// Child is the first failed child, when From is a Spawn; "" for any other call.
	Child RunID
	// IsGuess: this call failed, but the error of the run does not wrap it. The flow may
	// have dealt with that failure long before it failed itself.
	IsGuess bool
	// Why says in a sentence for a person what failed here.
	Why string
}

// ResetPoints are the calls at which a reset of a failed run may begin, the one to
// take by default first: give its From and KeepDone to a ResetRequest, and show the plan of
// that to whoever decides.
//
// They are the failed call that the error of the run wraps, the earliest of several, and
// each Spawn that has a failed or cancelled child, in the order the run made them. All after
// a point is made again, so the first one covers the others. Take a later one when the
// flow dealt with the earlier failure and that answer may stay, such as a card that was
// refused before another one paid. No program can see that, so Why says it to the person.
// When the error wraps no call, the last call that failed comes at the end, as a guess.
// A plain job has one point, FromBody.
//
// There is none when no call failed: then the flow's own code did, or the time of the run
// was over. Resume it once that is corrected, which keeps all that it saved. A run that is
// not failed has none either: one that is done or waits can be reset from any call.
//
// A point is no promise that the reset is allowed. PlanReset says so, and refuses one
// that would go back over what was given back. Once an undo of the run began, each Why says so.
//
// read reads the children of each Spawn until the first that failed, and nothing else. Only
// the Status of what it returns counts. A child that is gone (ErrNotFound) is passed over. read
// may be nil for a run without children.
func (v View) ResetPoints(read ReadRun) ([]ResetPoint, error) {
	if v.Status != RunFailed {
		return nil, nil
	}
	calls := v.calls()
	if !slices.ContainsFunc(calls, Record.RunsOrWaits) {
		return v.warnOfUndo([]ResetPoint{{From: FromBody, Why: "it is a plain job, which starts again as a whole"}}), nil
	}
	slices.SortStableFunc(calls, func(a, b Record) int { return cmp.Compare(a.Seq, b.Seq) })
	isWrapped := v.Err != nil && v.Err.Call != "" && slices.ContainsFunc(calls, func(r Record) bool {
		return r.Key == v.Err.Call && r.Status == StatusFailed
	})
	var out, guess []ResetPoint
	for _, r := range calls {
		switch {
		case r.Key == v.Anchor && isWrapped:
			out = append(out, ResetPoint{From: r.Key, Why: r.Key + " failed, and the error of the run comes from it"})
		case r.Key == v.Anchor:
			guess = append(guess, ResetPoint{From: r.Key, IsGuess: true, Why: r.Key + " is the last call that failed. " +
				"The error of the run does not say that it comes from it: the flow may have dealt with that"})
		case r.Kind == KindSpawn:
			child, status, err := v.failedChildOf(r, read)
			if err != nil {
				return nil, err
			}
			if child != "" {
				out = append(out, ResetPoint{From: r.Key, KeepDone: true, Child: child, Why: fmt.Sprintf("child %s of %s %s", child, r.Key, status)})
			}
		}
	}
	for i := range out {
		if later := out[i+1:]; len(later) > 0 {
			out[i].KeepDone = true // one of them at least is a Spawn: only one call is wrapped
			out[i].Why += ". Begin at " + later[0].From + " when the flow dealt with this and its answer may stay"
		}
	}
	if len(guess) > 0 {
		seq := v.seqOf(guess[0].From)
		guess[0].KeepDone = slices.ContainsFunc(out, func(p ResetPoint) bool { return v.seqOf(p.From) > seq })
	}
	return v.warnOfUndo(append(out, guess...)), nil
}

// warnOfUndo adds to each point that the calls of the attempt may be given back by now.
func (v View) warnOfUndo(points []ResetPoint) []ResetPoint {
	if _, holds := v.UndoHolds(); holds {
		for i := range points {
			points[i].Why += ". An undo of this run began, so a reset may be refused: the refusal names the ways on"
		}
	}
	return points
}

// seqOf is the place of a current call, 0 when there is none with the key.
func (v View) seqOf(key string) int64 {
	for _, r := range v.Records {
		if r.Key == key {
			return r.Seq
		}
	}
	return 0
}

// failedChildOf is the first child of a Spawn that failed or was cancelled, and its status;
// "" for none. A detached child counts only when a wait of the flow took an end of the group:
// else the flow never heard of it.
func (v View) failedChildOf(spawn Record, read ReadRun) (RunID, RunStatus, error) {
	if spawn.Detached && !v.heardOf(spawn) {
		return "", "", nil
	}
	for _, l := range v.Children {
		if l.Record != spawn.Key {
			continue
		}
		if read == nil {
			return "", "", fmt.Errorf("%w: the points of a run with children need a way to read them", ErrMisuse)
		}
		child, err := read(l.Run)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return "", "", err
		}
		if child.Status == RunFailed || child.Status == RunCancelled {
			return l.Run, child.Status, nil
		}
	}
	return "", "", nil
}

// heardOf reports whether a wait took an end of the group that the Spawn made.
func (v View) heardOf(spawn Record) bool {
	return slices.ContainsFunc(v.Records, func(r Record) bool {
		at, isEnd := AddressOf(SignalName(r.Took))
		return isEnd && at.Instance == v.Instance && at.Key == spawn.Key
	})
}
