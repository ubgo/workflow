package memory

import (
	"context"
	"maps"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// table is the journal.Table of the store: the run map. Every caller already
// holds the backend's lock.
type table struct{ b *Backend }

// Update implements journal.Table.
func (t table) Update(_ context.Context, fn func(journal.Tx) error) error { return t.b.update(t, fn) }

// Run implements journal.Tx: the state itself, for the store to change; nil
// when there is none.
func (t table) Run(id journal.RunID) (*journal.RunState, error) {
	t.b.touch(id)
	return t.b.runs[id], nil
}

// Create implements journal.Tx. A child's key is the library's own, so what is left of
// it after a prune stays as long as the run that made it; insert says more of a run
// that an engine makes.
func (t table) Create(st *journal.RunState) error {
	t.b.touch(st.Run)
	t.b.runs[st.Run] = st
	if t.b.meta[st.Run] == nil {
		t.b.made++
		m := &meta{seq: t.b.made}
		if st.Parent != nil {
			m.library, m.madeBy = true, st.Parent.Run
		}
		t.b.meta[st.Run] = m
		t.b.nameKey(st.Flow, st.Key, st.Run) // also of a child that RunInline starts
	}
	return nil
}

// Pruned implements journal.PrunedTx, from what a kept key says of its run.
func (t table) Pruned(id journal.RunID) (*journal.PrunedChild, error) {
	if p, ok := t.b.pruned[id]; ok {
		return &journal.PrunedChild{Run: id, Status: p.status}, nil
	}
	return nil, nil
}

// update runs one write of the journal's store, then takes the limit slots of
// every run the write left stopped. One write may stop runs the call never
// named (the parent of a changed child, the children of a cancelled run), and
// a stopped run holds nothing: when a later write makes it due again, it has
// to win its slots like any other run.
func (b *Backend) update(tx journal.Tx, fn func(journal.Tx) error) error {
	clear(b.touched)
	err := fn(tx)
	for id := range b.touched {
		if st := b.runs[id]; st != nil && st.Status.Stopped() {
			b.release(id, false)
		}
	}
	return err
}

// touch notes a run the current write reads or changes.
func (b *Backend) touch(id workflow.RunID) {
	b.touched[id] = true
	if b.undo != nil {
		b.undo.run(b, id)
	}
}

// undoLog keeps what the writes of one Create found, to put it back when one
// of its runs is refused.
type undoLog struct {
	runs   map[workflow.RunID]*journal.RunState // nil: it was not there
	meta   map[workflow.RunID]*meta
	keys   map[string]workflow.RunID // "": the key named no run
	groups map[groupID]*groupRow
	limits map[string]*limitRow // nil: the key had none
}

// allOrNone runs fn, which creates runs, and leaves nothing of it when it fails.
// keeps false says that fn changes nothing before it can fail, and needs no log.
func (b *Backend) allOrNone(keeps bool, fn func() error) error {
	if !keeps {
		return fn()
	}
	b.undo = &undoLog{
		runs:   map[workflow.RunID]*journal.RunState{},
		meta:   map[workflow.RunID]*meta{},
		keys:   map[string]workflow.RunID{},
		groups: map[groupID]*groupRow{},
		limits: map[string]*limitRow{},
	}
	defer func() { b.undo = nil }()
	err := fn()
	if err != nil {
		b.undo.restore(b)
	}
	return err
}

// run keeps a run as it is before the first change of it.
func (u *undoLog) run(b *Backend, id workflow.RunID) {
	if _, ok := u.runs[id]; ok {
		return
	}
	u.runs[id], u.meta[id] = clone(b.runs[id]), nil
	if m := b.meta[id]; m != nil {
		was := *m
		was.held = maps.Clone(m.held)
		u.meta[id] = &was
	}
}

// key keeps the run a key names before it names another.
func (u *undoLog) key(b *Backend, k string) {
	if _, ok := u.keys[k]; !ok {
		u.keys[k] = b.keys[k]
	}
}

// limit keeps a key's maximum before the first change of it.
func (u *undoLog) limit(b *Backend, key string) {
	if _, ok := u.limits[key]; !ok {
		u.limits[key] = b.limits[key]
	}
}

// group keeps a group's ends, for a group kept apart from its parent.
func (u *undoLog) group(b *Backend, id groupID) {
	if _, ok := u.groups[id]; ok {
		return
	}
	u.groups[id] = nil
	if g := b.groups[id]; g != nil {
		u.groups[id] = &groupRow{size: g.size, ends: maps.Clone(g.ends), closed: g.closed}
	}
}

// restore puts back everything the log kept.
func (u *undoLog) restore(b *Backend) {
	putBack(b.runs, u.runs, func(st *journal.RunState) bool { return st == nil })
	putBack(b.meta, u.meta, func(m *meta) bool { return m == nil })
	putBack(b.keys, u.keys, func(id workflow.RunID) bool { return id == "" })
	putBack(b.groups, u.groups, func(g *groupRow) bool { return g == nil })
	putBack(b.limits, u.limits, func(l *limitRow) bool { return l == nil })
}

// putBack writes the values was holds over m; one that was not there goes.
func putBack[K comparable, V any](m, was map[K]V, absent func(V) bool) {
	for k, v := range was {
		if absent(v) {
			delete(m, k)
		} else {
			m[k] = v
		}
	}
}
