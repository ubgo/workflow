package journal

import (
	"fmt"
	"slices"
	"time"
)

// This file is the one decision of what a start of a child does (design
// 6.2.3): a first start and a repeated one, by an engine's backend
// (Store.Create) and by RunInline (Store.Begin). Nothing else judges one.

// PrunedChild is what a kept key says of a child whose run was pruned.
type PrunedChild struct {
	Run    RunID
	Status RunStatus // its kept final status
}

// childStart is one start of a child as the write sees it.
type childStart struct {
	tx     Tx
	req    BeginRequest
	parent *RunState
	at     Address   // of the parent's call that starts it
	st     *RunState // the run the child's key names; nil: none
	b      Begun
}

// childRule is one row of the table: the first that holds decides.
type childRule struct {
	name  string
	holds func(c *childStart) bool
	do    func(c *childStart) error
}

var childRules = []childRule{
	{"started by this call", (*childStart).startedHere, func(*childStart) error { return nil }},
	{"answered no before", (*childStart).answered, (*childStart).unstarted},
	{"still stopping", (*childStart).stopping, (*childStart).askToStop},
	{"kept done", (*childStart).keptDone, (*childStart).deliverKept},
	{"run is gone", func(c *childStart) bool { return c.req.Pruned != nil }, (*childStart).endMissing},
	{"its signals are gone", (*childStart).lostSignals, (*childStart).endLost},
	{"starts again", func(c *childStart) bool { return c.st != nil }, (*childStart).again},
	{"refused, never made", func(c *childStart) bool { return c.req.Refused != nil }, (*childStart).endRefused},
	{"new", func(*childStart) bool { return true }, (*childStart).create},
}

// startChild decides the start of a child in the caller's write. st is the
// run its key names, nil when there is none.
func startChild(tx Tx, st *RunState, req BeginRequest) (*childStart, error) {
	parent, err := find(tx, req.Parent.Run)
	if err != nil {
		return nil, err
	}
	at, ok := ParseAddress(req.Parent.Address)
	if !ok || parent.openCall(at) == nil {
		return nil, fmt.Errorf("%w: the parent's call %s is no longer current", ErrLeaseLost, req.Parent.Address)
	}
	if !parent.isLeasedBy(req.ParentLease) { // a start is a write of the parent's pass
		return nil, fmt.Errorf("%w: the pass that starts child %s no longer holds run %s", ErrLeaseLost, req.Key, parent.Run)
	}
	call := parent.Calls[at.Key]
	link := *req.Parent
	link.Undoing = parent.Parent.isUndoing() || call != nil && call.Record.Compensates != ""
	req.Parent = &link
	c := &childStart{tx: tx, req: req, parent: parent, at: at, st: st}
	repeat := c.startedHere() || c.answered()
	r := childRules[slices.IndexFunc(childRules, func(r childRule) bool { return r.holds(c) })]
	if err := r.do(c); err != nil {
		return nil, err
	}
	if !c.b.Unstarted && c.st != nil { // nil: a new child waits for the one it replaces
		stopping := c.b.Stopping
		c.b = c.st.begun()
		c.b.Stopping = stopping
	}
	if !repeat { // it was said
		if err := c.noteDroppedItems(req.Now); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// link gives the child's end its place at the call that starts it. An error
// leaves the child as it was.
func (c *childStart) link(st *RunState) error {
	old := st.Parent
	st.Parent = c.req.Parent
	if err := st.linkToParent(c.tx, c.parent, c.at); err != nil {
		st.Parent = old
		return err
	}
	return nil
}

// Row 1.
func (c *childStart) startedHere() bool {
	return c.st != nil && c.st.Parent != nil && c.st.Parent.Address == c.req.Parent.Address
}

// Row 2. The mark names the call by its address, which holds the parent's
// instance (its generation) and attempt, so another attempt's never counts.
func (c *childStart) answered() bool { return c.parent.Delivered[c.mark()] }

func (c *childStart) mark() string { return c.req.Parent.Address + "~unstarted/" + c.req.Key }

func (c *childStart) unstarted() error {
	c.b = Begun{Unstarted: true, Status: RunFailed}
	return nil
}

// Row 3. An attempt whose lease ran out is over: its worker is dead.
func (c *childStart) stopping() bool {
	return c.st != nil && c.st.Status == RunRunning && !c.req.LeaseOver
}

func (c *childStart) askToStop() error {
	c.st.CancelAsked = true // so its attempt ends for good, never parks or fails
	if !slices.Contains(c.st.AskedBy, c.parent.Run) {
		c.st.AskedBy = append(c.st.AskedBy, c.parent.Run)
	}
	c.b.Stopping = true
	return nil
}

// Row 4. The child's place in the parent is this call from now on.
func (c *childStart) keptDone() bool {
	return c.st != nil && c.req.KeepDone && c.st.Status == RunDone
}

func (c *childStart) deliverKept() error {
	if err := c.link(c.st); err != nil {
		return err
	}
	return deliverEnd(c.tx, c.st, c.req.Now)
}

// Row 5. The call is linked to the run that is gone, so every rule that reads
// the call's children meets it, and takes it for one whose effects may stand.
func (c *childStart) endMissing() error {
	p := c.req.Pruned
	return c.endUnstarted(p.Run, false, &SavedError{Code: "notfound",
		Msg: fmt.Sprintf("%v: child run %s was pruned after it ended %s, so it cannot start again", ErrNotFound, p.Run, p.Status)})
}

// lostSignals reports whether a start again would need signals that a pruned
// generation of the child's last attempt took.
func (c *childStart) lostSignals() bool {
	return c.st != nil && !c.req.DropSignals && c.st.prunedSignals() != nil
}

// prunedSignals is the first pruned generation whose signals a start again
// would offer.
func (st *RunState) prunedSignals() *PastState {
	for _, p := range st.Past {
		if p.Offerable && p.Pruned != nil && p.Pruned.Took {
			return p
		}
	}
	return nil
}

// Row 6. The child is not changed: a reset with DropSignals starts it.
func (c *childStart) endLost() error {
	return c.endUnstarted(c.st.Run, false, &SavedError{Code: "notfound",
		Msg: fmt.Sprintf("%v: generation %d of child run %s was pruned with the signals it took, so it cannot start again as it ran: reset with DropSignals",
			ErrNotFound, c.st.prunedSignals().Generation, c.st.Run)})
}

// Row 7: the child starts again, and when the start is refused its new
// attempt ends in the same write, before a body runs.
func (c *childStart) again() error {
	if err := c.settleVersion(); err != nil {
		return err
	}
	if wait, err := c.judge(); wait || err != nil {
		return err
	}
	if c.req.Version == 0 { // a refused start whose call names no version waits for none
		c.req.Version = c.st.Pin
	}
	if err := c.startAgain(); err != nil {
		return err
	}
	if err := c.noteOtherInput(c.req.Now); err != nil {
		return err
	}
	if c.req.Refused == nil {
		return nil
	}
	c.st.stopFailed(c.req.Refused, "")
	c.st.Refused = true
	return deliverEnd(c.tx, c.st, c.req.Now)
}

// Row 8. Nothing was ever sent under this key: a definite no.
func (c *childStart) endRefused() error { return c.endUnstarted("", true, c.req.Refused) }

// Row 9.
func (c *childStart) create() error {
	if err := c.settleVersion(); err != nil {
		return err
	}
	if wait, err := c.judge(); wait || err != nil {
		return err
	}
	st := newRun(c.req)
	if err := c.link(st); err != nil {
		return err
	}
	c.st = st
	if err := c.tx.Create(st); err != nil {
		return err
	}
	return c.noteOtherInput(c.req.Now)
}

// settleVersion settles what only a start that runs a body asks for: that the
// input passes the child's check, and the version, when the call names none.
func (c *childStart) settleVersion() (err error) {
	if c.req.Refused != nil {
		return nil
	}
	if c.req.Unfit != nil {
		return fmt.Errorf("%w: %s", ErrDecode, c.req.Unfit.Msg)
	}
	if c.req.Version == 0 && c.req.PinNow != nil {
		c.req.Version, err = c.req.PinNow()
	}
	return err
}

// stub makes a RunState the end of a child that no run ends: run is the run
// the end names, "" for none.
type stub struct {
	run      RunID
	definite bool
}

// endUnstarted gives the parent's call a failed end the way every child's end
// reaches it, and marks the call, so row 2 answers every repeat.
func (c *childStart) endUnstarted(run RunID, definite bool, why *SavedError) error {
	if run != "" {
		c.parent.linkChild(run, c.at, c.req.Parent)
		if c.st != nil && c.st.Run == run {
			c.st.LetGo = false
		}
	}
	if err := openGroup(c.tx, c.parent, c.at, c.req.Parent); err != nil {
		return err
	}
	if a, _ := ParseAddress(c.req.Parent.Address); run == "" {
		c.parent.Groups[a.Key].Unmade++
	}
	end := &RunState{Run: RunID("~unstarted/" + c.req.Key), Flow: c.req.Flow, Key: c.req.Key, Status: RunFailed, Err: why, Parent: c.req.Parent,
		stub: &stub{run: run, definite: definite}}
	if err := deliverEnd(c.tx, end, c.req.Now); err != nil {
		return err
	}
	if c.parent.Delivered == nil {
		c.parent.Delivered = map[string]bool{}
	}
	c.parent.Delivered[c.mark()] = true
	return c.unstarted()
}

// wakeWaitingParents makes due each parent that waits for this attempt to end.
func wakeWaitingParents(tx Tx, st *RunState, now time.Time) error {
	asked := st.AskedBy
	st.AskedBy = nil
	for _, id := range asked {
		parent, err := tx.Run(id)
		if err != nil {
			return err
		}
		switch {
		case parent == nil:
		case parent.Status == RunWaiting:
			parent.due(now)
		case parent.Status == RunRunning:
			parent.Wake = true
		}
	}
	return nil
}

// ref is the run an end names.
func (st *RunState) ref() RunID {
	if st.stub != nil {
		return st.stub.run
	}
	return st.Run
}
