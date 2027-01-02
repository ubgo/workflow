package journal

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

// What a compensation speaks for, on one example. An order calls a parcel (parcel#0), the
// parcel calls a card (card#0) and then a courier, and the card charges.
//
//	parcel, attempt 1: card A charges under key 1; the courier fails.
//	A reset of the parcel from card#0.
//	parcel, attempt 2: card A runs again and asks for the charge under key 1; the courier fails.
//	A reset from card#0 with NextKey for it.
//	parcel, attempt 3: card B charges under key 2; the courier comes; the parcel ends done.
//	The order gives parcel#0 back, one refund.
//
// Two charges stand outside: key 1, asked for twice, and key 2. For each run below the
// refund, from the top down:
//
//   - claimOn finds the order's refund for parcel#0. It holds for the parcel, which ended
//     before the refund was made. Of a run that worked on after it, or whose worker was
//     found dead after it, nobody can say what of it the refund had seen: UndoneUnknown.
//     Only what is known to have begun after the refund is outside of it (over).
//   - claimBelow takes the claim one call down. Card B is of the last attempt (isOfLastAttempt),
//     which is what the order heard the result of: key 2 is given back.
//   - Card A is of older attempts. The parcel ended done, so its result said nothing of
//     them: no claim, and package undo gives key 1 back, once, since both tries had one key
//     (sameWork). Had attempt 3 asked for card A again under key 1, it would speak for the
//     older ones too, and nothing would stand.
//   - Had the parcel failed, its error would have named what it left, card A too. The order
//     may have given that back or not: UndoneUnknown (ofFailed), and a person has to look.
//   - Had the parcel given card#0 back itself, that refund is the nearer one and speaks
//     first. The order's stands behind it (since), for what the nearer one does not cover.
//   - Had the order refunded twice, with work of the parcel in between, only the later one can
//     speak for that work, and nobody knows whether it did (forEffect).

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
	last   time.Time // the latest that a try of it can have been at work
	where  int       // the generation it was made in
	try    int       // the attempt it was made in
	// firstSeq is the number of the record that first made it: the numbers of a
	// run only go up, over its attempts too.
	firstSeq int64
	ofFailed bool // it names a call that had failed for the flow: see compensationClaim.ofFailed
	open     bool // it may be at work still: see compensationClaim.open
}

// verb is what it did to its effect, for the list of a refusal.
func (u compensation) verb() string {
	if u.state == UndoneUnknown {
		return "may have given back"
	}
	return "gave back"
}

// requestName names what a compensation asked for: its request, and for a Do its action,
// since the same request sent by another action may be a second refund at another provider.
// A Run has no request, so its key in its attempt names it.
func (r Record) requestName() string {
	switch {
	case r.Request == "":
		return fmt.Sprintf("%s~a%d", r.Key, r.Attempt)
	case r.Kind == KindDo:
		return r.Request + "\x00" + r.Action
	}
	return r.Request
}

// compensations are the calls that undo an effect and are done, or may be, among the records
// that count holds for, the newest first. A done one is not taken back by asking again,
// whatever became of that. The child that it is may have done so since, when it went on
// alone, and then nobody knows here. It settles an older one that nobody knows about when it
// is the same request of the same action under the same key (requestName, SpeaksForKey): else
// both may have given the effect back, and both are listed. One that was refused is listed
// too when an older attempt had its refund (repeatsRefund).
func (v View) compensations(count func(Record, Stretch) bool) []compensation {
	var out []compensation
	no, all := declinedKeys{}, v.stretches()
	var unlinked map[string]int // read once a refused one asks
	for _, s := range all {
		no.add(s)
		for _, r := range s.Records {
			if unlinked == nil && r.Compensates != "" && r.Declined() {
				unlinked = doneWithoutLink(all)
			}
			if !r.mayHaveUndone(s, no) && !r.repeatsRefund(s, unlinked) || !count(r, s) {
				continue
			}
			u := compensation{Record: r, state: UndoneUnknown, first: r.Started, last: v.lastAtWork(r), firstSeq: r.Seq, where: s.Generation,
				try: max(s.Attempt, 1), open: !r.isKnownToBeOver() || v.isAtWork(r, s)}
			// A child that went on alone may have taken its refund back.
			if r.Status == StatusDone && !r.wentOn {
				u.state = UndoneDone
			}
			i := slices.IndexFunc(out, func(o compensation) bool {
				second := o.state == UndoneDone && u.state == UndoneUnknown && o.Seq != r.Seq && !o.SpeaksForKey() // it said nothing of what this one did
				return o.Compensates == r.Compensates && o.requestName() == r.requestName() && !second
			})
			if i < 0 {
				out = append(out, u)
				continue
			}
			last := latest(out[i].last, u.last)
			if out[i].state == UndoneUnknown && u.state == UndoneDone {
				u.first, u.firstSeq, out[i] = out[i].first, out[i].firstSeq, u
			}
			out[i].last = last
			out[i].open = out[i].state != UndoneDone && (out[i].open || u.open)
			out[i].firstSeq = min(out[i].firstSeq, r.Seq)
			if !r.Started.IsZero() && r.Started.Before(out[i].first) {
				out[i].first = r.Started
			}
		}
	}
	return out
}

// repeatsRefund reports whether Do r of stretch s, which was refused, asked for a refund again
// that an older attempt had got by code without the link: the same action sent the same key.
// The provider may have said no because the money is back, so nobody knows whether what r
// Compensates was given back. The older try stays work of the run all the same.
func (r Record) repeatsRefund(s Stretch, unlinked map[string]int) bool {
	if r.Kind != KindDo || !r.triesToUndo() || !r.hasMatchedKey() || !r.Declined() {
		return false
	}
	first, ok := unlinked[s.effectKey(r)]
	return ok && first < s.Attempt
}

// doneWithoutLink are the effects (effectKey) of the Do calls that are done and have no link,
// each with the first attempt that did it.
func doneWithoutLink(all []Stretch) map[string]int {
	out := map[string]int{}
	for _, s := range all { // the newest first
		for _, r := range s.Records {
			if r.Kind == KindDo && r.Compensates == "" && r.Status == StatusDone && r.hasMatchedKey() && !r.hasNoEffect() {
				out[s.effectKey(r)] = s.Attempt
			}
		}
	}
	return out
}

// isKnownToBeOver reports whether the work of a call ended when the call did, or with the
// last pass of its run. It may go on after that when nobody waits for it any more: the
// child of a Call whose Timeout passed, or an action that ran out of its time and ignores
// its context. Record.Ended says then when the wait was over.
func (r Record) isKnownToBeOver() bool {
	switch {
	case r.wentOn:
		return false
	case r.Status == StatusDone:
		return true
	case r.Kind == KindCall:
		return r.heardEnd()
	}
	late := func(e SavedError) bool { return hasCode(e.Code, codeTimeout) }
	return (r.Err == nil || !late(*r.Err)) && !slices.ContainsFunc(r.TryErrs, late)
}

// isAtWork reports whether call r of stretch s has a try that runs, or one to come, in a run
// that has not stopped.
func (v View) isAtWork(r Record, s Stretch) bool {
	return v.Status.isLive() && !r.Finished() && s.Instance == v.Instance && s.Attempt == v.Attempt
}

// heardEnd reports whether a Call got the end of its child, and the child did nothing since.
// One whose Timeout passed did not, and the child may have gone on.
func (r Record) heardEnd() bool {
	return !r.wentOn && (r.Status == StatusDone || r.Err != nil && r.Err.End != nil)
}

// lastAtWork is the latest that a try of call r of the run can have been at work, when it is
// known to be over (isKnownToBeOver). One that nobody saw end may have been until the last
// pass of the run did.
func (v View) lastAtWork(r Record) time.Time {
	last := latest(r.Started, r.Ended)
	if !r.Finished() || r.Ended.IsZero() && r.Status != StatusDone {
		last = latest(last, v.LastPass)
	}
	return last
}

func latest(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// ofGeneration are the compensations of the generation with this instance.
func (v View) ofGeneration(instance string) []compensation {
	return v.compensations(func(_ Record, s Stretch) bool { return s.Instance == instance })
}

// compensationsOf are the compensations that speak for effect e, a record of stretch s
// (sameWork). Where nobody can say which of several tries one gave back, it is unknown.
func (v View) compensationsOf(e Record, s Stretch) []compensation {
	if !e.isEffect() || e.Key == "" || v.undone != nil && len(v.undone) == 0 {
		return nil
	}
	work, unsure, failed := v.sameWork(e, s), map[string]bool{}, map[string]bool{}
	if v.isNeverUndone(work) {
		return nil
	}
	out := v.compensations(func(c Record, x Stretch) bool {
		speaks, sure := work.isUndoneBy(c, x)
		if speaks && !sure {
			unsure[c.requestName()] = true
		}
		if speaks && work.isOfFailed(c, x) {
			failed[c.requestName()] = true
		}
		return speaks
	})
	for i, u := range out {
		out[i].ofFailed = failed[u.requestName()]
		if unsure[u.requestName()] {
			out[i].state = UndoneUnknown
		}
	}
	return out
}

// tryOf is one try of a piece of work, as an attempt holds it.
type tryOf struct {
	call Record // the zero Record for a body
	in   Stretch
	sure bool // it is known to be about the very same effect
	same bool // it is the effect itself, or asked for it again under its key
}

// workTries are the tries of one piece of work, over the attempts of a generation.
type workTries []tryOf

// sameWork is what stretch s holds as record e (the zero Record: its body), with the tries of later
// attempts that stand for the same work: what is said of one of those is said of e too. This is the
// one test of how far a compensation reaches back over a reset. A later try is one when both had
// the same key, so they are one effect; or when no key matches them, the older one got no new key
// since, and the later one ended on a definite no, since the flow was then told of the older one;
// or when the later one ended before it sent anything and would have asked for the very same
// (Meant), at whichever place, or was at the same place where nobody can say what it would have
// asked for; or when the later one asked at that place for something else and was refused, since
// the flow was told of the older one then too (isToldBy). A later try with another action stands
// for the work too, and is never sure. If the flow could mean another try as well, or other work,
// it is not sure. Nor is anything about work that is done after an earlier try was left in doubt
// and nothing ties the two: that try may have done it too.
func (v View) sameWork(e Record, s Stretch) (out workTries) {
	out = workTries{{call: e, in: s, sure: true, same: true}}
	// It may have been done twice, and the flow was told of one. Not so when it failed with
	// nobody knowing: the flow was told of none, so its refund means all that the tries may have
	// made (workflow.Compensating says so).
	if e.Status == StatusDone && e.Unsure || e.Key == "" && s.BodyTwice {
		defer func() {
			for i := range out {
				out[i].sure = false
			}
		}()
	}
	for _, x := range v.stretches() {
		if x.Instance != s.Instance || x.Attempt <= s.Attempt || x.Pruned != nil {
			continue
		}
		if e.Key == "" {
			if s.BodyKey == "" || x.BodyKey != s.BodyKey || x.Called {
				continue
			}
			if keyed := s.BodyKeyed && x.BodyKeyed; keyed || x.BodyEnd == BodyNo {
				out = append(out, tryOf{in: x, sure: keyed || v.triesBefore(e, x) == 1, same: keyed})
			}
			continue
		}
		for _, r := range x.Records {
			if !e.isEffect() || r.Attempt <= e.Attempt {
				continue
			}
			if r.isUnasked() && !e.isUnasked() {
				if x.isUnsentFor(r, e, s) {
					out = append(out, tryOf{call: r, in: x})
				}
				continue
			}
			if r.Kind != e.Kind || r.StoodName() != e.StoodName() {
				if x.isToldBy(r, e, s) {
					out = append(out, tryOf{call: r, in: x})
				}
				continue
			}
			switch {
			case r.hasMatchedKey() && e.hasMatchedKey():
				if x.SentKey(r) == s.SentKey(e) {
					one := x.effectKey(r) == s.effectKey(e) // else it may be another effect, at another provider
					out = append(out, tryOf{call: r, in: x, sure: one, same: one && r.SpeaksForKey()})
				}
			case r.Status == StatusFailed && r.Definite && !x.hasNewKeyFor(e, s):
				out = append(out, tryOf{call: r, in: x, sure: !r.Unsure && r.Action == e.Action && v.triesBefore(r, x) == 1})
			}
		}
	}
	return out
}

// isUnsentFor reports whether call r of stretch x, which sent nothing, stands for work e of
// the older stretch s: it would have made that very request, or the flow was told of e by it
// (isToldBy). Where nobody can say what r would have asked for, its place says it.
func (x Stretch) isUnsentFor(r, e Record, s Stretch) bool {
	if r.isUnnamed() {
		return r.Key == e.Key
	}
	return r.Kind == e.Kind && r.Meant == e.Request || x.isToldBy(r, e, s)
}

// isToldBy reports whether the error of call r of stretch x named work e of the older
// stretch s to the flow: r asked for something else at the place of e, or is another kind
// of call there, and was refused. It did not when NextKey had given the request of e a new
// key, or when a call that x made before r had asked for e again and answers for it: under
// the key of e, by the same action. A flow that heard of e may have given it back, and link
// that to r, so nobody can say which of the two its refund was for.
func (x Stretch) isToldBy(r, e Record, s Stretch) bool {
	if r.Key != e.Key || !r.isRefused() || x.hasNewKeyFor(e, s) {
		return false
	}
	return !slices.ContainsFunc(x.Records, func(o Record) bool {
		return e.Request != "" && o.Request == e.Request && o.Seq < r.Seq && o.SpeaksForKey() &&
			(o.Kind != KindDo || o.Action == e.Action && e.hasMatchedKey())
	})
}

// hasNewKeyFor reports whether the request of call e of the older stretch s had a new key by the
// time of x, after NextKey or a definite no: x is then told nothing of e. A count only goes up.
// Older code kept none for a request that x did not make itself, and then nobody can say it.
func (x Stretch) hasNewKeyFor(e Record, s Stretch) bool {
	return e.hasMatchedKey() && x.Declines[e.Request] > s.Declines[e.Request]
}

// isRefused reports whether the call ended on a no whose error names what older attempts
// did in its place: a definite one, or that of a child, whichever of its calls or its own
// body said no, and whether or not other work of it is left.
func (r Record) isRefused() bool {
	return r.Status == StatusFailed && (r.Definite || r.Err != nil && r.Err.End != nil && IsPartialCode(r.Err.Code))
}

// triesBefore counts the attempts before that of call r, in stretch x, or of its body,
// in which the same work was done or may have been.
func (v View) triesBefore(r Record, x Stretch) int {
	made := map[int]bool{}
	for _, s := range v.stretches() {
		if s.isLineBefore(x) && s.Pruned.Stood {
			made[s.Attempt] = true // a line does not say what it did, so it may have been this
			continue
		}
		if s.Instance != x.Instance || s.Attempt >= x.Attempt {
			continue
		}
		if end := s.Trace(); r.Key == "" && (end == BodyDone || end == BodyUnknown) {
			made[s.Attempt] = true
		}
		for _, o := range s.Records {
			if r.Key != "" && o.Kind == r.Kind && o.StoodName() == r.StoodName() && o.isStandingEffect() {
				made[o.Attempt] = true
			}
		}
	}
	return len(made)
}

// isUndoneBy reports whether compensation c of stretch x speaks for the work: it names
// one of the tries, and was made from the attempt that made that try to the one it ended in.
func (w workTries) isUndoneBy(c Record, x Stretch) (speaks, sure bool) {
	for _, t := range w {
		if t.isNamedBy(c, x) {
			return true, t.sure
		}
	}
	return false, false
}

// isOfFailed reports whether compensation c of stretch x names a try that failed for the
// flow that made c. Such a call may stand for a child that ended done all the same: one
// that was waited for no longer, or one of an older attempt that was not asked again.
func (w workTries) isOfFailed(c Record, x Stretch) bool {
	return slices.ContainsFunc(w, func(t tryOf) bool { return t.isNamedBy(c, x) && t.call.Status == StatusFailed })
}

// isNamedBy reports whether compensation c of stretch x names the try.
func (t tryOf) isNamedBy(c Record, x Stretch) bool {
	return t.call.Key != "" && c.Compensates == t.call.Key && x.Instance == t.in.Instance && t.call.Attempt <= x.Attempt && x.Attempt <= t.in.Attempt
}

// isDone reports whether the try is known to have done its work.
func (t tryOf) isDone() bool {
	return t.call.Status == StatusDone || t.call.Key == "" && t.in.Trace() == BodyDone
}

// isHeardDone reports whether the flow was told that the work of the try is done: of child alone,
// or with nil of all that the try did. The record of a Spawn is done once its runs exist, so of
// these only the ends say it that the flow took. A run that left nothing counts as done.
func (v View) isHeardDone(t tryOf, child *ChildLink) bool {
	if t.call.Kind != KindSpawn || !t.isDone() {
		return t.isDone()
	}
	if t.call.wentOn && (child == nil || child.WentOn) { // it was started again alone since
		return false
	}
	took := v.endsTaken(t)
	if child != nil {
		return took[child.Run]
	}
	return !slices.ContainsFunc(t.in.Children, func(l ChildLink) bool { return l.Record == t.call.Key && !took[l.Run] })
}

// endsTaken are the runs of Spawn t of which the flow took an end that says that they are done,
// or left nothing. What was kept and not taken told the flow nothing.
func (v View) endsTaken(t tryOf) map[RunID]bool {
	at := Address{Instance: t.in.Instance, Attempt: t.call.Attempt, Key: t.call.Key}
	if out, known := v.ends[at]; known {
		return out
	}
	took := map[string]bool{}
	for _, r := range t.in.Records {
		took[r.Took] = true
	}
	out := map[RunID]bool{}
	for _, r := range t.in.Records {
		if r.Kind != KindSignal || !took[r.Key] {
			continue
		}
		var ends []ChildEnd
		switch r.ID {
		case at.GroupSignal():
			var g GroupEnd
			if json.Unmarshal(r.Output, &g) == nil {
				ends = g.Children
			}
		case at.EndedSignal():
			var e ChildEnd
			if json.Unmarshal(r.Output, &e) == nil {
				ends = []ChildEnd{e}
			}
		}
		for _, e := range ends {
			if e.Status == RunDone || e.NothingLeft || e.NoEffect || e.Definite {
				out[e.Ref.ID] = true
			}
		}
	}
	if v.ends != nil {
		v.ends[at] = out
	}
	return out
}

// compensationClaim is what the compensations of a call say of what the call
// did: that it was given back, or may have been. It is sure only of a run below the call
// that did nothing after the compensation was made, and says nothing of what is known to
// have begun after it. The zero claim covers nothing.
type compensationClaim struct {
	made      bool      // there is such a compensation
	lastMade  time.Time // when it was first made; of several, the last of them
	firstMade time.Time // of several, when the first of them was
	over      time.Time // the latest that one of them can have been at work: what began later is outside of all
	open      bool      // one of them may be at work still, so nothing is known to have begun after it, whatever over says
	uncertain bool      // nobody knows whether it did its work
	inherited bool      // the run is itself one that undid something, so it is judged with that
	// ofFailed: a run between the compensation and this one failed, or the call did for the
	// flow that made the compensation. That flow heard of a failure, and not of a result,
	// so it may have given back all that stood below the call.
	ofFailed bool
	by       compensatingCall // the call that is the compensation
	lastBy   compensatingCall // the call that was made at lastMade
	// behind is a claim from further above. Whoever made it may have been told of what this
	// claim does not speak for, by a result or an error, and may have given that back. It is
	// never sure. nil: none, as always with inherited, where the whole run is judged with
	// what it undid.
	behind *compensationClaim
}

// CallPlace is where a call was made: its key alone may be that of several.
type CallPlace struct {
	Run        RunID  // the run that made it
	Generation int    // from 1
	Attempt    int    // from 1
	Key        string // its key in that attempt: "refund#0"
}

// compensatingCall is a call that gave something back: its path, for a message, and
// where it is.
type compensatingCall struct {
	path string
	at   CallPlace
}

// callOf is the call of the run that is compensation u.
func (v View) callOf(u compensation) compensatingCall {
	return compensatingCall{CallName(v.highestGeneration(), u.where, u.Key), CallPlace{v.Run, u.where, u.try, u.Key}}
}

// forEffect is the nearest claim that may hold for effect s of run v, of this one and
// those behind it. That the run worked on after the compensation says nothing of when it
// made the effect: the flow that gave it back may have seen it, after a Timeout of its
// call. So only an effect that began later is outside, and any other is uncertain.
func (w compensationClaim) forEffect(v View, s Stand) compensationClaim {
	if w.isShortOf(v) {
		w = w.since(v, s.Record.began()) // zero for a body and a pruned generation: nobody saved when they began
	}
	if w.made && !w.inherited && v.LastPass.After(w.firstMade) {
		// It was at it between two compensations: only the later can have given that back,
		// and nobody can say whether it did.
		w.uncertain, w.by = true, w.lastBy
	}
	return w
}

// isShortOf reports whether run v worked on after the compensation was made, or may.
func (w compensationClaim) isShortOf(v View) bool {
	return w.made && !w.inherited && (v.Status == RunRunning || v.LastPass.After(w.lastMade))
}

// since is the nearest claim that may hold for what run v did from began on, zero when
// nobody knows since when: one that was not known to be over by then. It is uncertain where the run
// worked on after it.
func (w compensationClaim) since(v View, began time.Time) compensationClaim {
	for w.isShortOf(v) {
		if w.open || w.over.IsZero() || began.IsZero() || !began.After(w.over) {
			w.uncertain = true
			return w
		}
		if w.behind == nil {
			return compensationClaim{}
		}
		w = *w.behind
	}
	return w
}

// childrenBegan is when the first call that started each child began. A child of which
// nobody can say it is not there.
func (v View) childrenBegan() map[RunID]time.Time {
	out, unknown := map[RunID]time.Time{}, map[RunID]bool{}
	for _, s := range v.stretches() {
		if s.Pruned != nil && s.Pruned.Children > 0 {
			return nil // it may have started any of them before
		}
		calls := map[string]time.Time{}
		for _, r := range s.Records {
			calls[r.Key] = r.began()
		}
		for _, l := range s.Children {
			at := calls[l.Record]
			if was, ok := out[l.Run]; !ok || at.Before(was) {
				out[l.Run] = at
			}
			unknown[l.Run] = unknown[l.Run] || at.IsZero()
		}
	}
	for run := range unknown {
		if unknown[run] {
			delete(out, run)
		}
	}
	return out
}

// claimOn is what the compensations of effect r, a record of stretch s, say.
func (v View) claimOn(r Record, s Stretch) (w compensationClaim) {
	for _, u := range v.compensationsOf(r, s) {
		if !w.made || u.first.After(w.lastMade) {
			w.lastMade, w.lastBy = u.first, v.callOf(u)
		}
		if !w.made || u.first.Before(w.firstMade) {
			w.firstMade = u.first
		}
		w.over, w.open = latest(w.over, u.last), w.open || u.open
		if !w.made || u.state == UndoneUnknown && !w.uncertain {
			w.by = v.callOf(u)
		}
		w.ofFailed = w.ofFailed || u.ofFailed
		w.made, w.uncertain = true, w.uncertain || u.state == UndoneUnknown
	}
	return w
}
