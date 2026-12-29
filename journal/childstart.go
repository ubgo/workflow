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
	st     *RunState // the run the child's key names; nil: none
	// takeover: the caller runs children itself, one at a time, so a child it
	// finds running was left by a process that died.
	takeover bool

	running []*RunState // row 3: what still works for the old attempt
	b       Begun
}

// childRule is one row of the table: the first that holds decides.
type childRule struct {
	name  string
	holds func(c *childStart) (bool, error)
	do    func(c *childStart) error
}

var childRules = []childRule{
	{"started by this call", (*childStart).startedHere, func(*childStart) error { return nil }},
	{"answered no before", (*childStart).answered, (*childStart).unstarted},
	{"still stopping", (*childStart).stopping, (*childStart).askToStop},
	{"kept done", (*childStart).keptDone, (*childStart).deliverKept},
	{"pruned", func(c *childStart) (bool, error) { return c.req.Pruned != nil, nil }, (*childStart).endPruned},
	{"refused", func(c *childStart) (bool, error) { return c.req.Refused != nil, nil }, (*childStart).endRefused},
	{"start", func(*childStart) (bool, error) { return true, nil }, (*childStart).start},
}

// startChild decides the start of a child in the caller's write. st is the
// run its key names, nil when there is none.
func startChild(tx Tx, st *RunState, req BeginRequest, takeover bool) (*childStart, error) {
	parent, err := current(tx, req.Parent)
	if err != nil {
		return nil, err
	}
	c := &childStart{tx: tx, req: req, parent: parent, st: st, takeover: takeover}
	for _, r := range childRules {
		ok, err := r.holds(c)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if err := r.do(c); err != nil {
			return nil, err
		}
		if c.st != nil && !c.b.Unstarted {
			stopping := c.b.Stopping
			c.b = c.st.begun()
			c.b.Stopping = stopping
		}
		break
	}
	return c, nil
}

// Row 1.
func (c *childStart) startedHere() (bool, error) {
	return c.st != nil && c.st.Parent != nil && c.st.Parent.Address == c.req.Parent.Address, nil
}

// Row 2. The mark names the call by its address, which holds the parent's
// instance (its generation) and attempt, so another attempt's never counts.
func (c *childStart) answered() (bool, error) { return c.parent.Delivered[c.mark()], nil }

func (c *childStart) mark() string { return c.req.Parent.Address + "~unstarted/" + c.req.Key }

func (c *childStart) unstarted() error {
	c.b = Begun{Unstarted: true, Status: RunFailed}
	return nil
}

// Row 3.
func (c *childStart) stopping() (bool, error) {
	switch {
	case c.st == nil || c.takeover:
		return false, nil
	case c.st.Status == RunRunning:
		c.running = []*RunState{c.st}
	case c.req.Refused != nil && !(c.req.KeepDone && c.st.Status == RunDone):
		w, err := c.below()
		if err != nil {
			return false, err
		}
		c.running = w.running
	}
	return len(c.running) > 0, nil
}

func (c *childStart) askToStop() error {
	if c.st.Status != RunRunning {
		if err := cancelRun(c.tx, c.st, c.req.Now); err != nil {
			return err
		}
	}
	for _, r := range c.running {
		if r.Status != RunRunning {
			continue
		}
		r.CancelAsked = true // so its attempt ends for good, never parks or fails
		if !slices.Contains(r.AskedBy, c.parent.Run) {
			r.AskedBy = append(r.AskedBy, c.parent.Run)
		}
	}
	c.b.Stopping = true
	return nil
}

// Row 4.
func (c *childStart) keptDone() (bool, error) {
	return c.st != nil && c.req.KeepDone && c.st.Status == RunDone, nil
}

func (c *childStart) deliverKept() error {
	old := c.st.Parent
	c.st.Parent = c.req.Parent
	if err := link(c.tx, c.st); err != nil {
		c.st.Parent = old
		return err
	}
	return deliverEnd(c.tx, c.st, c.req.Now)
}

// Row 5.
func (c *childStart) endPruned() error {
	p := c.req.Pruned
	return c.endUnstarted(p.Run, false, &SavedError{Code: "notfound",
		Msg: fmt.Sprintf("%v: child run %s was pruned after it ended %s, so it cannot start again", ErrNotFound, p.Run, p.Status)})
}

// Row 6.
func (c *childStart) endRefused() error {
	if c.st == nil {
		return c.endUnstarted("", true, c.req.Refused)
	}
	w, err := c.below()
	if err != nil {
		return err
	}
	if !c.st.Status.Ended() {
		if err := cancelRun(c.tx, c.st, c.req.Now); err != nil {
			return err
		}
	}
	return c.endUnstarted(c.st.Run, !w.stands, c.req.Refused)
}

// Row 7.
func (c *childStart) start() (err error) {
	if c.st == nil {
		c.st, err = create(c.tx, c.req)
		return err
	}
	return startAgain(c.tx, c.st, c.req)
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
	if err := openGroup(c.tx, c.parent, c.req.Parent); err != nil {
		return err
	}
	end := &RunState{Run: RunID("unstarted:" + c.req.Key), Flow: c.req.Flow, Key: c.req.Key, Status: RunFailed, Err: why, Parent: c.req.Parent,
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

// tree is what a child's old attempts left, the child and every run below it.
type tree struct {
	running []*RunState // work a cancel of the child reaches: not below a Detach
	stands  bool        // an effect is done or unknown, or something cannot be told
}

// below reads the child and every run any attempt or generation of it, or of
// a run below it, started.
func (c *childStart) below() (tree, error) {
	var t tree
	seen := map[RunID]bool{}
	var walk func(id RunID, detached bool) error
	walk = func(id RunID, detached bool) error {
		if seen[id] {
			return nil
		}
		seen[id] = true
		st, err := c.tx.Run(id)
		if err != nil {
			return err
		}
		if st == nil { // pruned
			t.stands = true
			return nil
		}
		if st.Status == RunRunning && !detached {
			t.running = append(t.running, st)
		}
		t.stands = t.stands || id != c.st.Run && !st.Status.Ended() && st.Status != RunFailed || st.stands()
		links := slices.Clone(st.Children)
		for _, p := range st.Past {
			links = append(links, p.Children...)
		}
		for _, l := range links {
			if err := walk(l.Run, detached || l.Detached); err != nil {
				return err
			}
		}
		return nil
	}
	return t, walk(c.st.Run, false)
}

// stands reports whether something the run did, in any attempt or generation,
// stands or may: an effect that is done or unknown, or a plain job's body
// that ended without a definite no.
func (st *RunState) stands() bool {
	if st.effectsStand() || slices.ContainsFunc(st.Attempts, func(a AttemptEnd) bool { return a.Status == RunDone }) {
		return true
	}
	if st.plainJob() && !st.BodyStarted.IsZero() && (st.Status == RunRunning || !st.BodyDefinite) {
		return true
	}
	for _, a := range st.Attempts { // an attempt with no call in it was a job's body, whose outcome is not kept
		if !slices.ContainsFunc(st.Past, func(p *PastState) bool {
			return p.Attempt == a.N && slices.ContainsFunc(p.Records, func(s *Stored) bool { return s.Record.RunsOrWaits() })
		}) {
			return true
		}
	}
	return false
}

// stoppedFor makes due each parent that waits for this attempt to end.
func stoppedFor(tx Tx, st *RunState, now time.Time) error {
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
			parent.Status, parent.DueAt, parent.Waits = RunQueued, now, nil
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
