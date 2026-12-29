package journal

import (
	"context"
	"fmt"
	"time"
)

// Unstarted is a child of a Call or Spawn that no run stands for: its start
// was refused for good, or it was pruned (design 6.2.3).
type Unstarted struct {
	Flow, Key string
	Run       RunID // the pruned run; "" when there never was one
	Err       *SavedError
}

// Pruned is the end of a child whose run was pruned after it ended in status.
func Pruned(flow, key string, run RunID, status RunStatus) Unstarted {
	return Unstarted{Flow: flow, Key: key, Run: run, Err: &SavedError{Code: "notfound",
		Msg: fmt.Sprintf("%v: child run %s of flow %s was pruned after it ended %s, so it cannot start again", ErrNotFound, run, flow, status)}}
}

// EndUnstarted ends, for the parent's call, a child that is not started: the
// parent gets a failed end the way every child's end reaches it, a Call in
// its slot and a group in its count. A repeat changes nothing.
func (s *Store) EndUnstarted(ctx context.Context, u Unstarted, p *Parent, now time.Time) ([]Change, error) {
	return s.change(ctx, func(tx Tx) error {
		parent, err := current(tx, p)
		if err != nil {
			return err
		}
		if err := openGroup(tx, parent, p); err != nil {
			return err
		}
		st := &RunState{Run: u.Run, Flow: u.Flow, Key: u.Key, Status: RunFailed, Err: u.Err, Parent: p}
		if u.Run == "" { // nothing was started: a definite no, under an id that a repeat makes again
			st.Run, st.unstarted, st.BodyDefinite = RunID("unstarted:"+u.Key), true, true
		}
		return deliverEnd(tx, st, now)
	})
}

// waitFor notes on a child still running its old attempt that the parent's
// new call asks for it: the write that ends the attempt makes the parent due,
// and its pass asks again.
func (st *RunState) waitFor(p *Parent) { st.AskedBy = p.Run }

// stoppedFor makes due the parent that waits for this attempt to end.
func stoppedFor(tx Tx, st *RunState, now time.Time) error {
	id := st.AskedBy
	if id == "" {
		return nil
	}
	st.AskedBy = ""
	parent, err := tx.Run(id)
	if err != nil || parent == nil {
		return err
	}
	switch parent.Status {
	case RunWaiting:
		parent.Status, parent.DueAt, parent.Waits = RunQueued, now, nil
	case RunRunning:
		parent.Wake = true
	}
	return nil
}
