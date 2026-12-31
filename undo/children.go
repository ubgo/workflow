package undo

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// childRun is a run that a Call or Spawn of another run started.
type childRun struct {
	link     journal.ChildLink
	newest   int    // index in calls of the newest Call or Spawn that started it, -1 when gone
	starters []int  // the index of every Call or Spawn that reached it, in any attempt
	name     string // the name of the newest: "pay#0", "g2/pay#0"
}

// planChildren plans each child run a Call or Spawn of this run started, once,
// at the place of the newest record that started it.
func (w *runPlanner) planChildren() error {
	for _, c := range w.childRuns() {
		if w.planned[c.link.Run] {
			continue
		}
		w.planned[c.link.Run] = true
		// A child that a compensating Call or Spawn started gave something back:
		// undoing it would make the effect a second time. Any other is read, also
		// one whose Call was compensated: that is judged effect by effect.
		if len(c.starters) > 0 && !slices.ContainsFunc(c.starters, func(i int) bool { return w.calls[i].Compensates == "" }) {
			continue
		}
		if err := w.planChild(c); err != nil {
			return err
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
	add := func(links []journal.ChildLink, instance string, oldAttempt, generation int) {
		for _, l := range links {
			at := w.starterOf(l.Record, instance, oldAttempt)
			c, known := byRun[l.Run]
			if !known {
				c = &childRun{}
				byRun[l.Run] = c
				out = append(out, c)
			}
			if !known || at >= 0 && (c.newest < 0 || w.calls[at].Seq > w.calls[c.newest].Seq) {
				c.link, c.newest, c.name = l, at, names.name(generation, oldAttempt, l.Record)
			}
			if at >= 0 {
				c.starters = append(c.starters, at)
			}
		}
	}
	for _, s := range w.view.Past {
		add(s.Children, s.Instance, max(s.Attempt, 1), s.Generation)
	}
	add(w.view.Children, w.view.Instance, 0, w.view.Generation)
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
			path += "/" + spawnItem(c.link.Identity)
		}
	}
	v, err := w.read(run)
	if errors.Is(err, journal.ErrNotFound) {
		w.refuse(path, "child run "+string(run)+" is no longer kept")
		return nil
	}
	if err != nil {
		return err
	}
	if !v.Status.Stopped() { // a detached or spawned child may still be running
		return fmt.Errorf("%w: child run %s (%s) is %s: it may still make effects; undo once it stopped", workflow.ErrMisuse, run, path, v.Status)
	}
	if v.Dry {
		w.refuse(path, "child run "+string(run)+" is a rehearsal")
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

// spawnItem is a Spawn child's item key, "<hash>#<n>", from its identity.
func spawnItem(identity string) string { return identity[strings.LastIndexByte(identity, '/')+1:] }
