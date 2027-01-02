package undo

import (
	"errors"
	"fmt"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// childRun is a run that a Call or Spawn of another run started.
type childRun struct {
	link   journal.ChildLink
	first  journal.Stretch // the oldest stretch with a link to it, which knows its key
	newest int             // index in calls of the newest Call or Spawn that started it, -1 when gone
	name   string          // the name of the newest: "pay#0", "g2/pay#0"
}

// planChildren plans each child run a Call or Spawn of this run started, once,
// at the place of the newest record that started it.
func (w *runPlanner) planChildren() error {
	compensating := w.view.Compensating()
	for _, c := range w.childRuns() {
		if w.planned[c.link.Run] {
			continue
		}
		w.planned[c.link.Run] = true
		// A child that a compensating Call or Spawn started gave something back:
		// undoing it would make the effect a second time, and so it would while the
		// child is still at it. Any other is read, also one whose Call was
		// compensated: that is judged effect by effect.
		if compensating[c.link.Run] {
			if err := w.checkGivenBack(c.link.Run, w.path(c.name)); err != nil {
				return err
			}
			continue
		}
		if err := w.planChild(c); err != nil {
			return err
		}
	}
	return nil
}

// checkGivenBack fails while a run that gives something back, or one below it, has not
// stopped. One that is gone does nothing any more.
func (w *runPlanner) checkGivenBack(run journal.RunID, path string) error {
	v, err := w.read(run)
	if errors.Is(err, journal.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !v.Status.Stopped() {
		return fmt.Errorf("%w: child run %s (%s) is %s: it may still give something back; undo once it stopped", ErrNotStopped, run, path, v.Status)
	}
	w.digests[run] = digestOf(v) // one that goes on while Run undoes gives back what Run does
	for _, s := range append(slices.Clone(v.Past), journal.Stretch{Children: v.Children}) {
		for _, l := range s.Children {
			if w.planned[l.Run] {
				continue
			}
			w.planned[l.Run] = true
			if err := w.checkGivenBack(l.Run, path+"/"+l.Record); err != nil {
				return err
			}
		}
	}
	return nil
}

// childRuns lists the run's children in the order their links were saved, the
// links of old attempts and ended generations first.
func (w *runPlanner) childRuns() []*childRun {
	var out []*childRun
	byRun := map[journal.RunID]*childRun{}
	names := namerFor(w.view)
	add := func(s journal.Stretch, oldAttempt int) {
		for _, l := range s.Children {
			at := w.starterOf(l.Record, s.Instance, oldAttempt)
			c, known := byRun[l.Run]
			if !known {
				c = &childRun{first: s}
				byRun[l.Run] = c
				out = append(out, c)
			}
			if !known || at >= 0 && (c.newest < 0 || w.calls[at].Seq > w.calls[c.newest].Seq) {
				c.link, c.newest, c.name = l, at, names.name(s.Generation, oldAttempt, l.Record)
			}
		}
	}
	for _, s := range w.view.Past {
		add(s, max(s.Attempt, 1))
	}
	add(journal.Stretch{
		Generation: w.view.Generation,
		Attempt:    w.view.Attempt,
		Instance:   w.view.Instance,
		Children:   w.view.Children,
		Declines:   w.view.Declines,
	}, 0)
	return out
}

// starterOf is the index in calls of the Call or Spawn with this key, made in the
// instance and attempt that hold the link (oldAttempt is 0 for the current one). It
// is -1 when the record is gone.
func (w *runPlanner) starterOf(key, instance string, oldAttempt int) int {
	at := -1
	for i, r := range w.calls {
		if r.Key == key && r.instance == instance && r.oldAttempt == oldAttempt && (r.Kind == journal.KindCall || r.Kind == journal.KindSpawn) {
			at = i
		}
	}
	return at
}

// planChild reads one child and plans it at the place of the newest call that
// started it. It refuses one whose effects cannot be told, and fails on one that
// may still make more.
func (w *runPlanner) planChild(c *childRun) error {
	run, path := c.link.Run, w.path(c.name)
	var seq int64
	if c.newest >= 0 {
		r := w.calls[c.newest]
		seq = r.Seq
		if r.Kind == journal.KindSpawn {
			path += "/" + journal.ItemName(c.link.Identity)
		}
	}
	v, err := w.read(run)
	if errors.Is(err, journal.ErrNotFound) {
		w.refuse(path, "", w.compensations.of(run, 0, 0, ""), "child run "+string(run)+" is no longer kept", hadUndo(w.view.UndoBeganIn(c.link, c.first))+w.byHand())
		return nil
	}
	if err != nil {
		return err
	}
	if !v.Status.Stopped() { // a detached or spawned child may still be running
		return fmt.Errorf("%w: child run %s (%s) is %s: it may still make effects; undo once it stopped", ErrNotStopped, run, path, v.Status)
	}
	if v.Dry {
		w.refuse(path, "", compensation{}, "child run "+string(run)+" is a rehearsal, so it left nothing", "pass its name to undo.Skip")
		return nil
	}
	w.digests[run] = digestOf(v)
	effects, err := w.walk(v, path+"/")
	if err != nil {
		return err
	}
	w.placed = append(w.placed, placedEffects{seq: seq, effects: effects})
	return nil
}
