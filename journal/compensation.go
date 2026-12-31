package journal

import (
	"fmt"
	"slices"
	"time"
)

// Undone is what is known of a compensation.
type Undone string

const (
	UndoneDone    Undone = "done"    // it undid the effect
	UndoneUnknown Undone = "unknown" // it may or may not have
)

// compensation is one compensating request, and what is known of it.
type compensation struct {
	Record // the newest record that made it, or the one that is done
	state  Undone
	first  time.Time // when it was first made
	where  int       // the generation it was made in
	// firstSeq is the number of the record that first made it: the numbers of a
	// run only go up, over its attempts too.
	firstSeq int64
}

// verb is what it did to its effect, for the list of a refusal.
func (u compensation) verb() string {
	if u.state == UndoneUnknown {
		return "may have given back"
	}
	return "gave back"
}

// requestName names what a compensation asked for: its request, or for a Run,
// which has none, its key in its attempt.
func (r Record) requestName() string {
	if r.Request == "" {
		return fmt.Sprintf("%s~a%d", r.Key, r.Attempt)
	}
	return r.Request
}

// compensations are the calls that undo an effect and are done, or may be,
// among the records that count holds for, the newest first. A done one is never
// taken back, whatever became of asking again.
func (v View) compensations(count func(Record, Stretch) bool) []compensation {
	var out []compensation
	no := declinedKeys{}
	for _, s := range v.stretches() {
		no.add(s)
		for _, r := range s.Records {
			if r.Compensates == "" || !count(r, s) || !r.canHaveHappened(s, no) {
				continue
			}
			u := compensation{Record: r, state: UndoneUnknown, first: r.Started, firstSeq: r.Seq, where: s.Generation}
			if r.Status == StatusDone {
				u.state = UndoneDone
			}
			i := slices.IndexFunc(out, func(o compensation) bool { return o.Compensates == r.Compensates && o.requestName() == r.requestName() })
			if i < 0 {
				out = append(out, u)
				continue
			}
			if out[i].state == UndoneUnknown && u.state == UndoneDone {
				u.first, u.firstSeq, out[i] = out[i].first, out[i].firstSeq, u
			}
			out[i].firstSeq = min(out[i].firstSeq, r.Seq)
			if !r.Started.IsZero() && r.Started.Before(out[i].first) {
				out[i].first = r.Started
			}
		}
	}
	return out
}

// ofGeneration are the compensations of the generation with this instance.
func (v View) ofGeneration(instance string) []compensation {
	return v.compensations(func(_ Record, s Stretch) bool { return s.Instance == instance })
}

// compensationsOf are the compensations of effect e, a record of stretch s: those
// made from the attempt that made it to the one it ended in.
func (v View) compensationsOf(e Record, s Stretch) []compensation {
	if !e.isEffect() || e.Key == "" {
		return nil
	}
	return v.compensations(func(c Record, x Stretch) bool {
		return c.Compensates == e.Key && x.Instance == s.Instance && e.Attempt <= x.Attempt && x.Attempt <= s.Attempt
	})
}

// compensationClaim is what the compensations of a call say of what the call
// did: that it was given back, or may have been. It covers a run below the call
// only when that run did nothing after the compensation was made. The zero claim
// covers nothing.
type compensationClaim struct {
	made      bool      // there is such a compensation
	lastMade  time.Time // when it was first made; of several, the last of them
	firstMade time.Time // of several, when the first of them was
	uncertain bool      // nobody knows whether it did its work
	inherited bool      // the run is itself one that undid something, so it is judged with that
	by        string    // the call that is the compensation
	lastBy    string    // the call that was made at lastMade
}

// claimOn is what the compensations of effect r, a record of stretch s, say.
func (v View) claimOn(r Record, s Stretch) (w compensationClaim) {
	for _, u := range v.compensationsOf(r, s) {
		if !w.made || u.first.After(w.lastMade) {
			w.lastMade, w.lastBy = u.first, CallName(v.highestGeneration(), u.where, u.Key)
		}
		if !w.made || u.first.Before(w.firstMade) {
			w.firstMade = u.first
		}
		if !w.made || u.state == UndoneUnknown && !w.uncertain {
			w.by = CallName(v.highestGeneration(), u.where, u.Key)
		}
		w.made, w.uncertain = true, w.uncertain || u.state == UndoneUnknown
	}
	return w
}

// covers reports whether the claim may hold for a run: for one that ended before
// the compensation was made, so nothing of it changed since.
func (w compensationClaim) covers(v View) bool {
	return w.inherited || w.made && v.Status != RunRunning && !v.LastPass.After(w.lastMade)
}

// forOwnEffects is the claim on what the run itself did, of a run it covers. When
// the run was at it between two compensations, only the later can have given that
// back, and nobody can say whether it did.
func (w compensationClaim) forOwnEffects(v View) compensationClaim {
	if w.made && !w.inherited && v.LastPass.After(w.firstMade) {
		w.uncertain, w.by = true, w.lastBy
	}
	return w
}
