package undo

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	workflow "github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// child is a run that a Call or Spawn of another run started.
type child struct {
	link journal.ChildLink
	at   int    // index in recs of the newest Call or Spawn, -1 when gone
	all  []int  // every Call or Spawn record that reached the run, in any attempt
	name string // the newest link's place: "pay#0", "g2/pay#0"
}

// children plans each child run a Call or Spawn of this run started, once,
// at the place of the newest record that started it.
func (w *runWalk) children() error {
	for _, c := range w.started() {
		if w.seen[c.link.Run] {
			continue
		}
		w.seen[c.link.Run] = true
		// A child a compensating Call or Spawn started is the compensation
		// itself: never undone (design 4.7). Any other is read, also one whose
		// Call was compensated: what that covers is judged effect by effect.
		if len(c.all) > 0 && !slices.ContainsFunc(c.all, func(i int) bool { return w.recs[i].Compensates == "" }) {
			continue
		}
		if err := w.child(c); err != nil {
			return err
		}
	}
	return nil
}

// started lists the run's children in the order their links were saved, the
// links of old attempts and ended generations first.
func (w *runWalk) started() []*child {
	var out []*child
	byRun := map[journal.RunID]*child{}
	names := namerOf(w.v)
	look := func(links []journal.ChildLink, instance string, stretch, gen int) {
		for _, l := range links {
			at := w.starter(l.Record, instance, stretch)
			c, known := byRun[l.Run]
			if !known {
				c = &child{}
				byRun[l.Run] = c
				out = append(out, c)
			}
			if !known || at >= 0 && (c.at < 0 || w.recs[at].Seq > w.recs[c.at].Seq) {
				c.link, c.at, c.name = l, at, names.name(gen, stretch, l.Record)
			}
			if at >= 0 {
				c.all = append(c.all, at)
			}
		}
	}
	for _, s := range w.v.Past {
		look(s.Children, s.Instance, max(s.Attempt, 1), s.Generation)
	}
	look(w.v.Children, w.v.Instance, 0, w.v.Generation)
	return out
}

// starter is the index in recs of a link's Call or Spawn in the stretch that
// holds the link: same instance and attempt (stretch 0 is the current one). It
// is -1 when the record is gone.
func (w *runWalk) starter(key, instance string, stretch int) int {
	at := -1
	for i, r := range w.recs {
		if r.Key == key && r.instance == instance && r.stretch == stretch && (r.Kind == journal.KindCall || r.Kind == journal.KindSpawn) {
			at = i
		}
	}
	return at
}

// child reads one child and plans it at the place of its newest record. It
// refuses one whose effects cannot be told, and fails on one that may still
// make more.
func (w *runWalk) child(c *child) error {
	run, path := c.link.Run, w.path(c.name)
	var seq int64
	if c.at >= 0 {
		r := w.recs[c.at]
		seq = r.Seq
		if r.Kind == journal.KindSpawn {
			path += "/" + itemOf(c.link.Identity)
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
	w.at[run] = stampOf(v)
	steps, err := w.walk(v, path+"/")
	if err != nil {
		return err
	}
	w.blocks = append(w.blocks, block{seq: seq, steps: steps})
	return nil
}

// itemOf is a Spawn child's item key, "<hash>#<n>", from its identity.
func itemOf(identity string) string { return identity[strings.LastIndexByte(identity, '/')+1:] }
