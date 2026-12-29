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
		if !st.leased(lease) {
			return ErrLeaseLost
		}
		if st.Status == RunCancelled {
			return fmt.Errorf("%w: run %s was cancelled: start a new run", ErrRunEnded, run)
		}
		plan, err := PlanReset(st.view(), req, readerOf(tx))
		if err != nil {
			return err
		}
		if _, err := takeBack(tx, st); err != nil {
			return err
		}
		for _, a := range plan.stands { // before a cancel ends a child, so its end is judged with it
			child, err := find(tx, a.run)
			if err != nil {
				return err
			}
			child.settleEffect(a.generation, a.key)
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
		if err := cancelChildren(tx, st, st.Instance, again, true, "cancelled: its call runs again", now); err != nil {
			return err
		}
		if req.Inline {
			if err := s.endDead(tx, again, now); err != nil {
				return err
			}
		}
		for _, id := range plan.stop { // a detached run below a child that NextKey replaces
			below, err := find(tx, id)
			if err != nil {
				return err
			}
			if err := cancelRun(tx, below, now, false); err != nil {
				return err
			}
			st.note(now, fmt.Sprintf("run %s cancelled: the child it belongs to becomes a new one", id))
		}
		if err := st.accept(readerOf(tx), plan.accept); err != nil {
			return err
		}
		st.Children = kept
		for key, marks := range plan.marks {
			c := st.Calls[key]
			c.Record.Compensation = marks
			st.Calls[key] = st.stored(c.Record, c.Input)
		}
		st.moveFrom(plan.fromSeq, req.DropSignals, false, again, now)
		raise(st, plan.Raises) // the history says under which counts it ran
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
		if st.Status == RunRunning && st.CancelAsked && !s.holds(st.Run) {
			if err := cancelRun(tx, st, now, true); err != nil {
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

// settleEffect saves an operator's word that an effect of the run stands: on the
// effect itself, where it holds over any number of resets of the run's parents,
// until a compensation of it says something else.
func (st *RunState) settleEffect(generation int, key string) {
	if generation == st.Generation {
		if c := st.Calls[key]; c != nil {
			r := c.Record
			r.Compensation = r.settled(st.records(), st.Attempt)
			st.Calls[key] = st.stored(r, c.Input)
		}
		return
	}
	for _, p := range st.Past {
		if !p.Offerable || p.Generation != generation {
			continue
		}
		recs := p.stretch().Records
		for i, c := range p.Records {
			if r := c.Record; r.Key == key {
				r.Compensation = r.settled(recs, p.Attempt)
				p.Records[i] = st.stored(r, c.Input)
			}
		}
	}
}

// leaving are the identities to raise when every current record goes to
// history: what was declined, what a finished compensation undid, which under
// its old key would come back as undone, with the requests that undid it, and
// what an operator's word that an effect stands still owes.
func (st *RunState) leaving() []string {
	out, recs := st.declined(0), st.records()
	for _, r := range recs {
		out = append(out, r.owes()...)
	}
	for _, u := range undoneAmong(recs, st.Attempt) {
		if u.unknown() {
			continue
		}
		if u.effect.Request != "" {
			out = append(out, u.effect.Request)
		}
		out = append(out, u.effect.compensatedBy(recs)...)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// moveFrom moves every record created at or after seq to the history of the
// current stretch, with the signals the library sent it. A signal from
// outside that a moved wait took goes along when drop is set, and is kept
// again otherwise, as is a child's end that a moved wait took. The body that
// ran goes along (trace.go); going says that it continues as new.
func (st *RunState) moveFrom(seq int64, drop, going bool, children []ChildLink, now time.Time) *PastState {
	called := st.called()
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
	p := st.past(moved, children)
	p.Declines = st.declinesOf(moved)
	if key, end := st.ran(going); end != "" {
		p.BodyKey, p.BodyEnd, p.BodyKeyed, p.Called = key, end, st.BodyKeyed && !st.BodyUnsure, called
		if len(moved)+len(children) == 0 { // the body is all there is to keep
			st.Past = append(st.Past, p)
		}
	}
	p.Ended = now
	return p
}
