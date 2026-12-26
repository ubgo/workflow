package journal

import (
	"context"
	"fmt"
	"slices"
)

// Reset implements Journal.
func (s *Store) Reset(ctx context.Context, run RunID, lease Lease, req ResetRequest) error {
	if req.Now.IsZero() {
		req.Now = s.opt.Now()
	}
	now := req.Now
	return s.t.Update(ctx, func(tx Tx) error {
		st, err := find(tx, run)
		if err != nil {
			return err
		}
		if req.Parent != "" {
			return s.resetForParent(tx, st, lease, req)
		}
		if !st.leased(lease) {
			return ErrLeaseLost
		}
		if st.Status == RunCancelled {
			return fmt.Errorf("%w: run %s was cancelled: start a new run", ErrRunEnded, run)
		}
		plan, err := PlanReset(st.view(), req)
		if err != nil {
			return err
		}
		if err := takeBack(tx, st); err != nil {
			return err
		}
		was := st.Status // a child's end, delivered by its cancel, may change it
		var again, kept []ChildLink
		for _, l := range st.Children {
			if c := st.Calls[l.Record]; c != nil && c.Record.Seq < plan.fromSeq {
				kept = append(kept, l)
			} else {
				again = append(again, l)
			}
		}
		if err := cancelChildren(tx, st, again, true, "cancelled: its call runs again", now); err != nil {
			return err
		}
		st.Children = kept
		raise(st, plan.Raises)
		st.moveFrom(plan.fromSeq, req.DropSignals, again)
		st.Attempts = append(st.Attempts, AttemptEnd{N: st.Attempt, From: plan.From, Status: was, Ended: now})
		st.Attempt++
		st.Token++
		st.Operator, st.CancelAsked = false, false
		st.KeepDone, st.DropSignals, st.TimeoutFrom = req.KeepDone, req.DropSignals, now
		st.fresh(now)
		if was == RunChanged {
			return unmark(tx, st, now)
		}
		return nil
	})
}

// resetForParent is a Reset with Parent, for a store whose children are
// started by a write of their own: fenced on the parent, idempotent by the
// address.
func (s *Store) resetForParent(tx Tx, st *RunState, lease Lease, req ResetRequest) error {
	if st.Parent == nil {
		return fmt.Errorf("%w: run %s was not started by a parent", ErrMisuse, st.Run)
	}
	parent, err := find(tx, st.Parent.Run)
	if err != nil {
		return err
	}
	if !parent.leased(lease) || st.Status == RunRunning {
		return ErrLeaseLost
	}
	if st.Parent.Address == req.Parent {
		return nil
	}
	p := *st.Parent
	p.Address = req.Parent
	return startAgain(tx, st, &p, st.Pin, req.DropSignals, req.KeepDone, req.Now)
}

// raise adds one to the decline count of each identity.
func raise(st *RunState, identities []string) {
	for _, id := range identities {
		if st.Declines == nil {
			st.Declines = map[string]int{}
		}
		st.Declines[id]++
	}
}

// declined are the identities of the current requests created at or after seq
// whose last outcome was a definite no.
func (st *RunState) declined(seq int64) []string {
	var out []string
	for _, c := range st.Calls {
		if c.Record.Seq >= seq && c.Record.Kind == KindDo && c.Record.Declined() && c.Record.Request != "" {
			out = append(out, c.Record.Request)
		}
	}
	slices.Sort(out)
	return out
}

// leaving are the identities to raise when every current record goes to
// history: what was declined, and what a finished compensation undid, which
// under its old key would come back as undone.
func (st *RunState) leaving() []string {
	out := st.declined(0)
	for _, c := range st.Calls {
		if e := st.Calls[c.Record.Compensates]; e != nil && c.Record.Status == StatusDone {
			for _, id := range identities(st.Children, e.Record) {
				if !slices.Contains(out, id) {
					out = append(out, id)
				}
			}
		}
	}
	return out
}

// moveFrom moves every record created at or after seq to the history of the
// current stretch, with the signals the library sent it. A signal from
// outside that a moved wait took goes along when drop is set, and is kept
// again otherwise, as is a child's end that a moved wait took.
func (st *RunState) moveFrom(seq int64, drop bool, children []ChildLink) *PastState {
	var moved []*Stored
	took := map[string]bool{}
	for k, c := range st.Calls {
		if c.Record.Seq < seq {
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
		case internal && st.open(addr) == nil:
			moved = append(moved, s)
		case !internal && took[s.Record.Key] && drop:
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
	return st.past(moved, children)
}
