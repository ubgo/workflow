package journal

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// Reset implements Journal.
func (s *Store) Reset(ctx context.Context, run RunID, lease Lease, req ResetRequest) ([]Change, error) {
	if req.Now.IsZero() {
		req.Now = s.opt.Now()
	}
	now := req.Now
	return s.change(ctx, func(tx Tx) error {
		st, err := find(tx, run)
		if err != nil {
			return err
		}
		if !st.isLeasedBy(lease) {
			return ErrLeaseLost
		}
		if st.Status == RunCancelled {
			return wasCancelled(run)
		}
		plan, steps, err := planReset(st.view(), req, readerOf(tx))
		if err != nil {
			return err
		}
		if req.Seen != "" {
			switch now, err := markOf(st.view(), req, plan, steps, readerOf(tx)); {
			case err != nil:
				return err
			case now != req.Seen:
				return notSeen(run)
			}
		}
		if up, err := takeBack(tx, st); err != nil {
			return err
		} else if up == nil {
			if err := st.markWentOn(tx, now); err != nil {
				return err
			}
		}
		was := st.Status // a child's end, delivered by its cancel, may change it
		kept, again := st.splitChildren(steps.fromSeq)
		if err := s.stopBelow(tx, st, again, steps.stop, req); err != nil {
			return err
		}
		if err := st.saveAcceptance(readerOf(tx), steps.replaced); err != nil {
			return err
		}
		st.Children = kept
		st.moveFrom(archiveOptions{From: steps.fromSeq, DropSignals: req.DropSignals, Children: again}, now)
		raise(st, plan.Raises) // the history says under which counts it ran
		st.Attempts = append(st.Attempts, AttemptEnd{N: st.Attempt, From: plan.From, Status: was, Ended: now, Undone: st.Undone})
		st.Token++
		st.Operator, st.CancelAsked = false, false
		st.StateAttempt = StateAttempt{Attempt: st.Attempt + 1, KeepDone: req.KeepDone, DropSignals: req.DropSignals, TimeoutFrom: now}
		st.startFresh(now)
		if err := st.forgetUndoneAbove(tx); err != nil {
			return err
		}
		if was == RunChanged {
			return unmark(tx, st, now)
		}
		return nil
	})
}

// splitChildren are the links of the calls before seq, which a reset keeps, and the others.
func (st *RunState) splitChildren(seq int64) (kept, again []ChildLink) {
	for _, l := range st.Children {
		if c := st.Calls[l.Record]; c != nil && c.Record.Seq < seq {
			kept = append(kept, l)
		} else {
			again = append(again, l)
		}
	}
	return kept, again
}

// stopBelow cancels the children of the calls that a reset makes again, and the detached runs
// below a child that NextKey replaces.
func (s *Store) stopBelow(tx Tx, st *RunState, again []ChildLink, detached []RunID, req ResetRequest) error {
	if err := cancelAll(tx, st, st.Instance, again, EventLine{Msg: "cancelled: its call runs again"}, req.Now); err != nil {
		return err
	}
	if req.Inline {
		if err := s.endDead(tx, again, req.Now); err != nil {
			return err
		}
	}
	for _, id := range detached {
		below, err := find(tx, id)
		if err != nil {
			return err
		}
		if err := cancelRun(tx, below, req.Now); err != nil {
			return err
		}
		st.note(req.Now, fmt.Sprintf("run %s cancelled: the child it belongs to becomes a new one", id))
	}
	return nil
}

// endDead ends the runs of links, and those below them, that were asked to stop
// and that no pass of this process holds: for a host whose passes end with their
// process.
func (s *Store) endDead(tx Tx, links []ChildLink, now time.Time) error {
	for _, l := range links {
		st, err := tx.Run(l.Run)
		if err != nil {
			return err
		}
		if st == nil {
			continue
		}
		if st.Status == RunRunning && st.CancelAsked && !s.isHeld(st.Run) {
			if err := endCancelled(tx, st, now); err != nil {
				return err
			}
		}
		if err := s.endDead(tx, st.Children, now); err != nil {
			return err
		}
	}
	return nil
}

// raise adds one to the decline count of each identity, once however often it
// is named.
func raise(st *RunState, identities []string) {
	slices.Sort(identities)
	for _, id := range slices.Compact(identities) {
		if st.Declines == nil {
			st.Declines = map[string]int{}
		}
		st.Declines[id]++
	}
}

// raisesFrom reports whether a reset that makes the calls from seq on again gives
// this one a new key, unless it is held (heldIn): its last outcome was a definite no.
func (r Record) raisesFrom(seq int64) bool {
	return r.Seq >= seq && r.Kind == KindDo && r.Declined() && r.Request != ""
}

// refusedKeys says what becomes of each key that got a definite no in the current attempt,
// when the calls from seq on, and with job the body of a plain job, are made again: the
// identities that get a new one, and the keys that stay as they are. A plan and a start
// again both ask it, so a plan says what the start does.
func (v View) refusedKeys(seq int64, job bool) (raised []string, kept []heldKey) {
	now := v.stretches()[0]
	held := v.heldIn(now)
	refused := func(id string) {
		if h := held[id]; h.done != 0 {
			kept = append(kept, h)
		} else {
			raised = append(raised, id)
		}
	}
	if job && now.isBodyKeyDeclined() {
		refused(BodyKey(v.Instance))
	}
	for _, r := range now.Records {
		if r.raisesFrom(seq) {
			refused(r.Request)
		}
	}
	return raised, kept
}

// declined are the identities that get a new key when all calls of the run, and with job
// its body, are made again.
func (st *RunState) declined(job bool) []string {
	no := job && st.hasBodyDeclined()
	for _, c := range st.Calls {
		no = no || c.Record.raisesFrom(0)
	}
	if !no { // the common case: the history need not be read
		return nil
	}
	raised, _ := st.view().refusedKeys(0, job)
	return raised
}

// heldKey is a key that did its work in one attempt, or may have, and got a definite
// no in a later one that does not settle it: the provider had forgotten the key, or the no
// is no answer to the key (Record.SpeaksForKey), or it came from another action. A new key
// could do the work a second time, so only NextKey gives one, for who has asked the provider.
type heldKey struct {
	id            string // the identity
	effect        string // what stands or may (effectKey)
	other         string // the action that did it, or may have, when the no came from another one
	call          string // the call that got the no; FromBody: the body
	key           string // as it was sent
	open          bool   // nobody knows whether the first of the two did the work
	why           string // the no is no answer to the key, and why; "": it is one
	pruned        int    // the generation, when all that is left of attempt done is a line that names no key
	done, refused int    // the attempts
}

// whyNoAnswer says why the definite no of a Do is no answer to the key of its request, ""
// when it is one: the words after "the no of attempt 2" in a line of a plan.
func (r Record) whyNoAnswer() string {
	switch {
	case r.SpeaksForKey():
		return ""
	case !r.Keyed:
		return "came from an action that sends no key"
	case r.hasNoEffect():
		return "came from an action that changes nothing"
	}
	return "came before the action read its key"
}

// heldIn are the held keys among the definite answers of a stretch, by identity.
// What was given back does not stand, so it holds no key. A pruned line of which something
// stands or may holds each of them: nobody can say under which key that was sent.
func (v View) heldIn(g Stretch) map[string]heldKey {
	refused := map[string]string{} // the identity of each key
	why := map[string]string{}     // of each key whose no is no answer to it, why not
	action := map[string]string{}  // the action that got the no
	calls := map[string]string{}
	for _, r := range g.Records {
		if r.raisesFrom(0) {
			refused[g.SentKey(r)], calls[r.Request] = r.Request, r.Key
			why[g.SentKey(r)], action[g.SentKey(r)] = r.whyNoAnswer(), r.Action
		}
	}
	if g.isBodyKeyDeclined() {
		id := BodyKey(g.Instance)
		refused[g.BodyKey], calls[id] = id, FromBody
	}
	if len(refused) == 0 {
		return nil
	}
	out := map[string]heldKey{}
	pruned := 0 // the newest attempt of the generation that has such a line; 0: none has
	note := func(key, effect, other string, attempt int, open bool) {
		if id := refused[key]; id != "" && (out[id].done == 0 || out[id].open && !open) { // the newest, but one that is known to have done it says more
			out[id] = heldKey{id: id, effect: effect, other: other, call: calls[id], key: key, open: open, why: why[key], done: attempt, refused: g.Attempt}
		}
	}
	for _, s := range v.stretches() {
		if s.mayStandPruned(g) {
			pruned = max(pruned, s.Attempt)
		}
		if s.Instance != g.Instance || s.Attempt >= g.Attempt {
			continue
		}
		for _, r := range s.Records {
			if !r.isStandingEffect() || !r.maySendKey() || v.isGivenBack(r, s) {
				continue
			}
			key, other := s.SentKey(r), ""
			if r.Kind == KindDo && r.Action != action[key] {
				other = r.Action
			}
			unsettled := why[key] != "" || other != ""
			if r.Status == StatusDone && r.hasMatchedKey() || unsettled && (r.IsKeyOpen() || !r.hasMatchedKey()) {
				note(key, s.effectKey(r), other, s.Attempt, r.Status != StatusDone)
			}
		}
		if s.BodyEnd == BodyDone && s.BodyKeyed {
			note(s.BodyKey, s.BodyKey, "", s.Attempt, false)
		}
	}
	for key, id := range refused {
		if pruned > 0 && out[id].done == 0 {
			out[id] = heldKey{id: id, call: calls[id], key: key, open: true, pruned: g.Generation, done: pruned, refused: g.Attempt}
		}
	}
	return out
}

// mayStandPruned reports whether the stretch is the line of an older attempt of generation
// g, and something of it stands or may.
func (s Stretch) mayStandPruned(g Stretch) bool { return s.isLineBefore(g) && s.Pruned.mayStand() }

// isLineBefore reports whether the stretch is the line that a prune left of an older attempt
// of generation g. One of the same number and another instance is another generation.
func (s Stretch) isLineBefore(g Stretch) bool {
	return s.Pruned != nil && s.Generation == g.Generation && s.Attempt < g.Attempt &&
		(s.Pruned.Instance == "" || g.Instance == "" || s.Pruned.Instance == g.Instance)
}

// says is a line of a plan about a held key. of tells the generation, or is "".
func (h heldKey) says(of string) string {
	what := h.call
	if what == FromBody {
		what = "the body"
	}
	if h.pruned > 0 {
		return fmt.Sprintf("%s%s was refused in attempt %d, and generation %d of attempt %d, which was pruned, may have done it under the same key, so it keeps that key: ask the provider whether it was done",
			what, of, h.refused, h.pruned, h.done)
	}
	if h.other != "" {
		did := "was done"
		if h.open {
			did = "got no answer"
		}
		return fmt.Sprintf("%s%s %s in attempt %d with action %s, and the no of attempt %d came from another action, so it keeps that key: ask the provider of %s whether it stands",
			what, of, did, h.done, h.other, h.refused, h.other)
	}
	if h.open {
		return fmt.Sprintf("%s%s got no answer in attempt %d, and the no of attempt %d %s, so it keeps that key: ask the provider whether it was done",
			what, of, h.done, h.refused, h.why)
	}
	if h.why != "" {
		return fmt.Sprintf("%s%s was done in attempt %d, and the no of attempt %d %s, so it keeps that key",
			what, of, h.done, h.refused, h.why)
	}
	return fmt.Sprintf("%s%s was done in attempt %d and refused in attempt %d under one key, so it keeps that key: ask the provider which of the two holds",
		what, of, h.done, h.refused)
}

// sortedHeld are held keys in the order of their calls' names.
func sortedHeld(held map[string]heldKey) []heldKey {
	return slices.SortedFunc(maps.Values(held), func(a, b heldKey) int { return strings.Compare(a.call, b.call) })
}

// archiveOptions say what moveFrom moves to the history, and why.
type archiveOptions struct {
	From int64 // the records created at or after it move; 0: all
	// DropSignals: a signal from outside that a moved wait took goes along. Else
	// it is kept again.
	DropSignals bool
	// Continues: the run continues as new, so its body is done, and a start again
	// from its first generation offers the signals that went along.
	Continues bool
	Children  []ChildLink // the children that go along
}

// isOfferedTo reports whether signal r, which wait took, passes every SinceReached once a
// reset keeps it again: the store kept it after that wait, or it passed already. An older one
// was taken by a wait that asks for no such thing, perhaps after one with SinceReached had
// passed over it, and that one must pass over it again.
func (r Record) isOfferedTo(wait Record) bool { return r.Offered || r.Seq > wait.Seq }

// offerUntaken marks the signals that the moved waits would have taken, had a pass come to them
// before the reset: each open wait has the first one of its names that came after it was reached
// and before its deadline. So an answer counts alike, however soon a worker read it. took has the
// signals that a moved wait took: those are no open wait's, as those of the waits that stay.
// Signals has the kept signals in the store's order.
func (st *RunState) offerUntaken(moved []*Stored, took map[string]Record) {
	var open []Record
	for _, c := range moved {
		if r := c.Record; r.Status == StatusWaiting && (r.Kind == KindWait || r.Kind == KindSelect) {
			open = append(open, r)
		}
	}
	slices.SortFunc(open, func(a, b Record) int { return cmp.Compare(a.Seq, b.Seq) })
	has := map[string]bool{} // the signals that a wait has already
	for key := range took {
		has[key] = true
	}
	for _, c := range st.Calls {
		has[c.Record.Took] = true
	}
	for _, wait := range open {
		names := wait.signalNames()
		for i, s := range st.Signals {
			r := s.Record
			inTime := r.Seq > wait.Seq && (wait.WakeAt.IsZero() || r.At.Before(wait.WakeAt))
			if has[r.Key] || !slices.Contains(names, r.ID) || !r.Offered && !inTime {
				continue
			}
			has[r.Key] = true
			if !r.Offered {
				r.Offered = true
				st.Signals[i] = st.stored(r, nil)
			}
			break
		}
	}
}

// dropOffers takes back what was offered and never read, as an answer to one wait or a signal that
// an earlier reset offered: after a reset with DropSignals a new wait with SinceReached waits for
// a new one. A signal that a wait which stays has taken, or may take, keeps its offer.
func (st *RunState) dropOffers() {
	var stays []string
	isTaken := map[string]bool{}
	for _, c := range st.Calls {
		isTaken[c.Record.Took] = true
		if r := c.Record; r.Status == StatusWaiting && (r.Kind == KindWait || r.Kind == KindSelect) {
			stays = append(stays, r.signalNames()...)
		}
	}
	for i, s := range st.Signals {
		r := s.Record
		if _, internal := AddressOf(r.ID); internal || !r.Offered || isTaken[r.Key] || slices.Contains(stays, r.ID) {
			continue
		}
		r.Offered = false
		st.Signals[i] = st.stored(r, nil)
	}
}

// moveFrom moves records to the history of the current stretch, with the signals
// the library sent them. The end of a child that a moved wait took is kept again.
// The body that ran goes along (bodyOutcome).
func (st *RunState) moveFrom(o archiveOptions, now time.Time) {
	called := st.hasCalls()
	var moved []*Stored
	took := map[string]Record{} // by signal: the wait that took it
	for k, c := range st.Calls {
		if c.Record.Seq < o.From {
			continue
		}
		moved = append(moved, c)
		if c.Record.Took != "" {
			took[c.Record.Took] = c.Record
		}
		delete(st.Calls, k)
		delete(st.Groups, k)
	}
	var signals []*Stored
	offered := false
	for _, s := range st.Signals {
		addr, internal := AddressOf(s.Record.ID)
		switch {
		case internal && st.openCall(addr) == nil:
			moved = append(moved, s)
		case !internal && took[s.Record.Key].Took != "" && o.DropSignals:
			moved = append(moved, s)
		case took[s.Record.Key].Took != "":
			r := s.Record
			r.Offered = r.isOfferedTo(took[r.Key])
			signals, offered = append(signals, st.stored(r, nil)), true
		default:
			signals = append(signals, s)
		}
	}
	st.Signals = signals
	if offered {
		st.sortSignals()
	}
	switch {
	case !o.DropSignals:
		st.offerUntaken(moved, took)
	case !o.Continues:
		st.dropOffers()
	}
	key, end := st.bodyOutcome()
	if len(moved)+len(o.Children) == 0 && end == "" { // nothing to keep
		return
	}
	p := st.archive(moved, o.Children)
	p.Declines = st.declinesOf(moved)
	if end != "" {
		if o.Continues {
			end = BodyDone
		}
		p.BodyKey = key
		p.BodyEnd = end
		p.BodyKeyed = st.BodyKeyed && !st.BodyUnsure
		p.BodyTwice = st.BodyTwice
		p.Called = called
	}
	p.Ended, p.Offerable = now, o.Continues
	if o.Continues { // a body ran, so the stretch is in the history
		st.leaveDeliveries(p)
	}
}
