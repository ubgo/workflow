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
// of each try of a call or a job that is not over, and of all that stands of the children it
// looked into and of every run below them: who looks at a plan looks at each try too. A call
// that asked to run later made no try, so one that polls does not change it. A step that
// changes nothing outside does not change it, but for the first one of a run: before it, the
// run may be a job that does its work in its body.
func markOf(v View, req ResetRequest, plan ResetPlan, steps resetSteps, read ReadRun) (string, error) {
	plan.Mark, plan.Read = "", nil
	type tries struct {
		Key    string
		Status Status
		Tries  int
	}
	open := []tries{{Key: FromBody, Tries: v.BodyTries}}
	for _, r := range v.Records {
		if r.isEffect() && !r.hasNoEffect() && !r.Finished() {
			if r.Status == StatusSnooze {
				r.Status = StatusRetry
			}
			open = append(open, tries{r.Key, r.Status, r.Tries})
		}
	}
	h := sha256.New()
	enc := json.NewEncoder(h)
	if err := enc.Encode(struct {
		Generation            int
		NextKey               []string
		KeepDone, DropSignals bool
		Plan                  ResetPlan
		Open                  []tries
	}{v.Generation, slices.Sorted(slices.Values(req.NextKey)), req.KeepDone, req.DropSignals, plan, open}); err != nil {
		return "", err
	}
	seen := map[RunID]bool{}
	for _, run := range slices.Concat(steps.looked, steps.replaced) {
		if seen[run] {
			continue
		}
		seen[run] = true
		if err := Standings(read, run, func(s Standing) error {
			return enc.Encode(struct {
				Facts standingFacts
				Tries int
				Ended time.Time
			}{s.facts(), s.Record.Tries, s.Record.Ended})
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
