package journal

import (
	"fmt"
	"slices"
	"time"
)

// This file is the one decision of what a start of a child does: a first start
// and a repeated one, by an engine's backend (Store.Create) and by RunInline
// (Store.Begin). Nothing else judges one.

// PrunedChild is what a kept key says of a child whose run was pruned.
type PrunedChild struct {
	Run    RunID     // the run that is gone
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
	link.Undoing = parent.givesBack() || call != nil && call.Record.Compensates != "" ||
		st != nil && parent.hasLink() && parent.view().linkedChildren()[childAsked{st.Run, link.Identity}] // also when the code forgot the link since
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

// hasLink reports whether any kept call of the run has a link (Record.Compensates). It is asked
// first at the start of each child of a Spawn, which may be thousands: a view would copy the run.
func (st *RunState) hasLink() bool {
	for _, c := range st.Calls {
		if c.Record.Compensates != "" {
			return true
		}
	}
	return slices.ContainsFunc(st.Past, func(p *PastState) bool {
		return slices.ContainsFunc(p.Records, func(c *Stored) bool { return c.Record.Compensates != "" })
	})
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

// startedHere is row 1: the child belongs to this very call already.
func (c *childStart) startedHere() bool {
	return c.st != nil && c.st.Parent != nil && c.st.Parent.Address == c.req.Parent.Address
}

// answered is row 2: the call was told before that nothing starts. The mark
// names the call by its address, which holds the parent's instance (its
// generation) and attempt, so another attempt's never counts.
func (c *childStart) answered() bool { return c.parent.Delivered[c.mark()] }

func (c *childStart) mark() string { return c.req.Parent.Address + "~unstarted/" + c.req.Key }

func (c *childStart) unstarted() error {
	c.b = Begun{Unstarted: true, Status: RunFailed}
	return nil
}

// stopping is row 3: the child has not ended. An attempt whose lease ran out is
// over: its worker is dead.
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

// keptDone is row 4: the reset keeps a child that ended done. The child's place
// in the parent is this call from now on.
func (c *childStart) keptDone() bool {
	return c.st != nil && c.req.KeepDone && c.st.Status == RunDone
}

func (c *childStart) deliverKept() error {
	if err := c.link(c.st); err != nil {
		return err
	}
	return deliverEnd(c.tx, c.st, c.req.Now)
}

// endMissing is row 5: the child was pruned. The call is linked to the run that
// is gone, so every rule that reads the call's children meets it, and takes it
// for one whose effects may stand.
func (c *childStart) endMissing() error {
	return c.endUnstarted(stub{run: c.req.Pruned.Run}, &SavedError{Code: "notfound", Msg: c.missing().Error()})
}

// missing says that the child was pruned, and what an operator can do.
func (c *childStart) missing() error {
	p, call := c.req.Pruned, c.at.Key
	if id := c.req.Parent.Identity; c.req.Parent.Size > 0 {
		v := c.parent.view()
		links := append(v.childrenOf(v.stretches()[0].record(call)), ChildLink{Record: call, Run: p.Run, Identity: id})
		call += "/" + shortItem(links, id)
	}
	return fmt.Errorf("%w: child run %s was pruned after it ended %s, so it cannot start again, and nobody can say here what of it stands. "+
		"Look at the provider first. Then reset run %s from %s with NextKey(%q), or the run above it from its own call with NextKey, "+
		"which makes a new child that does everything again under new keys. A reset with KeepDone leaves a child that is done as it is",
		ErrNotFound, p.Run, p.Status, c.parent.Run, c.at.Key, call)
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

// endLost is row 6: signals the child would need are gone. The child is not
// changed: a reset with DropSignals starts it.
func (c *childStart) endLost() error {
	return c.endUnstarted(stub{run: c.st.Run, was: c.st}, &SavedError{Code: "notfound",
		Msg: fmt.Sprintf("%v: generation %d of child run %s was pruned with the signals it took, so it cannot start again as it ran: reset with DropSignals",
			ErrNotFound, c.st.prunedSignals().Generation, c.st.Run)})
}

// again is row 7: the child starts again, and when the start is refused its new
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
	c.st.sayWhatIsLeft()
	return deliverEnd(c.tx, c.st, c.req.Now)
}

// endRefused is row 8: the start is refused and there is no child. Nothing was
// ever sent under this key: a definite no.
func (c *childStart) endRefused() error { return c.endUnstarted(stub{definite: true}, c.req.Refused) }

// create is row 9: the child is new.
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

// stub makes a RunState the end of a child that no run ends.
type stub struct {
	run      RunID     // that the end names; "": none
	was      *RunState // that run as its last attempt left it, nil when it is gone
	definite bool      // the end is a definite no
}

// endUnstarted gives the parent's call a failed end the way every child's end
// reaches it, and marks the call, so row 2 answers every repeat.
func (c *childStart) endUnstarted(end stub, why *SavedError) error {
	if end.run != "" {
		c.parent.linkChild(end.run, c.at, c.req.Parent)
		if c.st != nil && c.st.Run == end.run {
			c.st.LetGo = false
		}
	}
	if err := openGroup(c.tx, c.parent, c.at, c.req.Parent); err != nil {
		return err
	}
	if end.run == "" {
		c.parent.Groups[c.at.Key].Unmade++
	}
	child := &RunState{
		StateIdentity: StateIdentity{Run: RunID("~unstarted/" + c.req.Key), Flow: c.req.Flow, Key: c.req.Key},
		StateStanding: StateStanding{Status: RunFailed, Err: why},
		StateFamily:   StateFamily{Parent: c.req.Parent},
		stub:          &end,
	}
	if err := deliverEnd(c.tx, child, c.req.Now); err != nil {
		return err
	}
	c.parent.remember(c.mark())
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
