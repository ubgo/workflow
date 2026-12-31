package journal

import (
	"context"
	"fmt"
	"slices"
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
// this one a new key: its last outcome was a definite no.
func (r Record) raisesFrom(seq int64) bool {
	return r.Seq >= seq && r.Kind == KindDo && r.Declined() && r.Request != ""
}

// declined are the identities of the current requests created at or after seq
// whose last outcome was a definite no.
func (st *RunState) declined(seq int64) []string {
	var out []string
	for _, c := range st.Calls {
		if c.Record.raisesFrom(seq) {
			out = append(out, c.Record.Request)
		}
	}
	slices.Sort(out)
	return out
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
	p := st.archive(moved, o.Children)
	p.Declines = st.declinesOf(moved)
	if key, end := st.bodyOutcome(); end != "" {
		if o.Continues {
			end = BodyDone
		}
		p.BodyKey = key
		p.BodyEnd = end
		p.BodyKeyed = st.BodyKeyed && !st.BodyUnsure
		p.Called = called
		if len(moved)+len(o.Children) == 0 { // the body is all there is to keep
			st.Past = append(st.Past, p)
		}
	}
	p.Ended, p.Offerable = now, o.Continues
	if o.Continues { // a body ran, so the stretch is in the history
		st.leaveDeliveries(p)
	}
}
