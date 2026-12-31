package journal

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

// notSeen refuses a reset whose plan is no longer the one that somebody looked at.
func notSeen(run RunID) error {
	return fmt.Errorf("%w: run %s: plan again, look at it, and reset with the new mark", ErrPlanChanged, run)
}

// markOf is the mark of a plan: a digest of what was asked for, of what the plan says, and
// of all that stands of the children it looked into and of every run below them. A step
// that changes nothing outside does not change it, but for the first one of a run: before
// it, the run may be a job that does its work in its body.
func markOf(v View, req ResetRequest, plan ResetPlan, steps resetSteps, read ReadRun) (string, error) {
	plan.Mark, plan.Read = "", nil
	h := sha256.New()
	enc := json.NewEncoder(h)
	if err := enc.Encode(struct {
		Generation            int
		NextKey               []string
		KeepDone, DropSignals bool
		Plan                  ResetPlan
	}{v.Generation, slices.Sorted(slices.Values(req.NextKey)), req.KeepDone, req.DropSignals, plan}); err != nil {
		return "", err
	}
	seen := map[RunID]bool{}
	for _, run := range slices.Concat(steps.looked, steps.replaced) {
		if seen[run] {
			continue
		}
		seen[run] = true
		if err := Standings(read, run, func(s Standing) error {
			r := s.Record
			return enc.Encode(struct {
				Run                                       RunID
				Live, Gone, Done, GivenBack, Reached, Cut bool
				Word                                      Undone
				Generation, Attempt, Tries                int
				Key, Request                              string
				Ended                                     time.Time
			}{s.Run, s.Live, s.Gone, s.Done, s.GivenBack, s.Reached, s.Pruned, s.Word, s.Generation, s.Attempt, r.Tries, r.Key, r.Request, r.Ended})
		}); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil)[:16]), nil
}

// readOnce reads each run once, so that a plan and its mark speak of the same state of it.
func readOnce(read ReadRun) ReadRun {
	type answer struct {
		v   View
		err error
	}
	had := map[RunID]answer{}
	return func(id RunID) (View, error) {
		a, ok := had[id]
		if !ok {
			a.v, a.err = read(id)
			had[id] = a
		}
		return a.v, a.err
	}
}
