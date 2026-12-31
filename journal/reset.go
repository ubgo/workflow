package journal

import (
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
		if _, err := takeBack(tx, st); err != nil {
			return err
		}
		was := st.Status // a child's end, delivered by its cancel, may change it
		var again, kept []ChildLink
		for _, l := range st.Children {
			if c := st.Calls[l.Record]; c != nil && c.Record.Seq < steps.fromSeq {
				kept = append(kept, l)
			} else {
				again = append(again, l)
			}
		}
		if err := cancelAll(tx, st, st.Instance, again, EventLine{Msg: "cancelled: its call runs again"}, now); err != nil {
			return err
		}
		if req.Inline {
			if err := s.endDead(tx, again, now); err != nil {
				return err
			}
		}
		for _, id := range steps.stop { // a detached run below a child that NextKey replaces
			below, err := find(tx, id)
			if err != nil {
				return err
			}
			if err := cancelRun(tx, below, now); err != nil {
				return err
			}
			st.note(now, fmt.Sprintf("run %s cancelled: the child it belongs to becomes a new one", id))
		}
		if err := st.saveAcceptance(readerOf(tx), steps.replaced); err != nil {
			return err
		}
		st.Children = kept
		st.moveFrom(archiveOptions{From: steps.fromSeq, DropSignals: req.DropSignals, Children: again}, now)
		raise(st, plan.Raises) // the history says under which counts it ran
		st.Attempts = append(st.Attempts, AttemptEnd{N: st.Attempt, From: plan.From, Status: was, Ended: now})
		st.Token++
		st.Operator, st.CancelAsked = false, false
		st.StateAttempt = StateAttempt{Attempt: st.Attempt + 1, KeepDone: req.KeepDone, DropSignals: req.DropSignals, TimeoutFrom: now}
		st.startFresh(now)
		if was == RunChanged {
			return unmark(tx, st, now)
		}
		return nil
	})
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

// declined are the identities that get a new key when the run's calls, and with body
// the body of a plain job, are made again: their last outcome was a definite no, and
// they are not held.
func (st *RunState) declined(body bool) []string {
	var out []string
	for _, c := range st.Calls {
		if c.Record.raisesFrom(0) {
			out = append(out, c.Record.Request)
		}
	}
	if body {
		out = append(out, BodyKey(st.Instance))
	}
	if len(out) == 0 {
		return nil
	}
	v := st.view()
	held := v.heldIn(v.stretches()[0])
	out = slices.DeleteFunc(out, func(id string) bool { return held[id].done != 0 })
	slices.Sort(out)
	return out
}

// heldKey is a key that did its work in one attempt, or may have, and got a definite
// no in a later one that does not settle it: the provider had forgotten the key, or
// the no came before the action read it, or from another action. A new key could do the work a second time,
// so only NextKey gives one, for who has asked the provider.
type heldKey struct {
	id            string // the identity
	effect        string // what stands or may (effectKey)
	other         string // the action that did it, or may have, when the no came from another one
	call          string // the call that got the no; FromBody: the body
	key           string // as it was sent
	open          bool   // nobody knows whether the first of the two did the work
	unread        bool   // the no came before the action read the key
	done, refused int    // the attempts
}

// heldIn are the held keys among the definite answers of a stretch, by identity.
// What was given back does not stand, so it holds no key.
func (v View) heldIn(g Stretch) map[string]heldKey {
	refused := map[string]string{} // the identity of each key
	unread := map[string]bool{}    // the keys whose no came from a try that did not read them
	action := map[string]string{}  // the action that got the no
	calls := map[string]string{}
	for _, r := range g.Records {
		if r.Kind == KindDo && r.Declined() && r.hasMatchedKey() {
			refused[g.SentKey(r)], calls[r.Request] = r.Request, r.Key
			unread[g.SentKey(r)], action[g.SentKey(r)] = r.KeyUse == KeyUnread, r.Action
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
	note := func(key, effect, other string, attempt int, open bool) {
		if id := refused[key]; id != "" && (out[id].done == 0 || out[id].open && !open) { // the newest, but one that is known to have done it says more
			out[id] = heldKey{id: id, effect: effect, other: other, call: calls[id], key: key, open: open, unread: unread[key], done: attempt, refused: g.Attempt}
		}
	}
	for _, s := range v.stretches() {
		if s.Instance != g.Instance || s.Attempt >= g.Attempt {
			continue
		}
		for _, r := range s.Records {
			if !r.isStandingEffect() || !r.hasMatchedKey() || v.isGivenBack(r, s) {
				continue
			}
			key, other := s.SentKey(r), ""
			if r.Kind == KindDo && r.Action != action[key] {
				other = r.Action
			}
			if r.Status == StatusDone || (unread[key] || other != "") && r.IsKeyOpen() {
				note(key, s.effectKey(r), other, s.Attempt, r.Status != StatusDone)
			}
		}
		if s.BodyEnd == BodyDone && s.BodyKeyed {
			note(s.BodyKey, s.BodyKey, "", s.Attempt, false)
		}
	}
	return out
}

// says is a line of a plan about a held key. of tells the generation, or is "".
func (h heldKey) says(of string) string {
	what := h.call
	if what == FromBody {
		what = "the body"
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
		return fmt.Sprintf("%s%s got no answer in attempt %d, and the no of attempt %d came before the action read its key, so it keeps that key: ask the provider whether it was done",
			what, of, h.done, h.refused)
	}
	if h.unread {
		return fmt.Sprintf("%s%s was done in attempt %d, and the no of attempt %d came before the action read its key, so it keeps that key",
			what, of, h.done, h.refused)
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

// moveFrom moves records to the history of the current stretch, with the signals
// the library sent them. The end of a child that a moved wait took is kept again.
// The body that ran goes along (bodyOutcome).
func (st *RunState) moveFrom(o archiveOptions, now time.Time) {
	called := st.hasCalls()
	var moved []*Stored
	took := map[string]bool{}
	for k, c := range st.Calls {
		if c.Record.Seq < o.From {
			continue
		}
		moved = append(moved, c)
		if c.Record.Took != "" {
			took[c.Record.Took] = true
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
		case !internal && took[s.Record.Key] && o.DropSignals:
			moved = append(moved, s)
		case took[s.Record.Key]: // it was taken in time once, so it passes every SinceReached
			r := s.Record
			r.Offered = true
			signals, offered = append(signals, st.stored(r, nil)), true
		default:
			signals = append(signals, s)
		}
	}
	st.Signals = signals
	if offered {
		st.sortSignals()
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
