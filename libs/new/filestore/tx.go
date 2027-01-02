package filestore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// Update implements journal.Table: one writer at a time in the whole folder,
// for the length of one change. ctx ends the wait for the folder, never a change
// that has begun.
func (t *table) Update(ctx context.Context, fn func(journal.Tx) error) error {
	return t.locked(ctx, func() error {
		x := &tx{t: t, runs: map[journal.RunID]*open{}}
		err := fn(x)
		if err == nil {
			err = x.save()
		}
		if err != nil {
			for id := range x.runs { // what it held may never have reached the disk
				delete(t.cache, id)
			}
		}
		for id, o := range x.runs {
			if o.st.Status.Stopped() { // it may never be asked for again
				delete(t.cache, id)
			}
		}
		return err
	})
}

// tx is one Update: the runs it opened, in order.
type tx struct {
	t     *table
	runs  map[journal.RunID]*open
	order []journal.RunID
}

type open struct {
	st     *journal.RunState
	before []byte // the index as it was read; nil for a new run
}

func (x *tx) add(id journal.RunID, o *open) *journal.RunState {
	x.runs[id] = o
	x.order = append(x.order, id)
	return o.st
}

// Run implements journal.Tx.
func (x *tx) Run(id journal.RunID) (*journal.RunState, error) {
	if o := x.runs[id]; o != nil {
		return o.st, nil
	}
	dir := x.t.runDir(id)
	if x.t.cache[id] == nil { // the first look at it, or one of a run at rest
		removeTemp(dir)
		removeTemp(filepath.Join(dir, recordsDir))
	}
	b, err := os.ReadFile(filepath.Join(dir, indexFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ix, err := readIndex(b)
	if err != nil {
		return nil, fmt.Errorf("filestore: run %s: %w", id, err)
	}
	if ix.Run != id {
		return nil, fmt.Errorf("filestore: the folder of run %s holds run %s", id, ix.Run)
	}
	st := ix.RunState
	x.t.of(&st)
	st.Calls = make(map[string]*journal.Stored, len(ix.CallRevs))
	for _, k := range slices.Sorted(maps.Keys(ix.CallRevs)) { // the same damage is the same error each time
		rev := ix.CallRevs[k]
		if st.Calls[k], err = x.t.record(id, rev); err != nil {
			return nil, err
		}
		if has := st.Calls[k].Record.Key; has != k {
			return nil, fmt.Errorf("filestore: run %s, record file %d: it holds call %s in the place of %s", id, rev, has, k)
		}
	}
	if st.Signals, err = x.t.records(id, ix.SignalRevs); err != nil {
		return nil, err
	}
	for i, p := range st.Past {
		if p.Records, err = x.t.records(id, ix.PastRevs[i]); err != nil {
			return nil, err
		}
	}
	return x.add(id, &open{st: &st, before: b}), nil
}

// Create implements journal.Tx.
func (x *tx) Create(st *journal.RunState) error {
	x.add(st.Run, &open{st: st})
	return nil
}

// save writes every run that changed: the record files first, which nothing
// names yet, then the indexes. One index is one rename. Several go into the
// commit file first, and its rename is the moment the write happened: from
// then on it is finished, by this Update or by the next.
func (x *tx) save() error {
	c := commit{Indexes: map[journal.RunID]json.RawMessage{}}
	for _, id := range x.order {
		o := x.runs[id]
		b, err := x.t.prepare(o.st, o.before)
		if err != nil {
			return err
		}
		if b != nil {
			c.Indexes[id] = b
		}
	}
	if len(c.Indexes) > 1 {
		b, err := json.Marshal(c)
		if err != nil {
			return err
		}
		if err := x.t.put(filepath.Join(x.t.dir, commitFile), b); err != nil {
			return err
		}
		if x.t.finish(c) != nil {
			return nil // it is written: the next Update finishes it, or says why it cannot
		}
	} else {
		for id, b := range c.Indexes {
			if err := x.t.put(filepath.Join(x.t.runDir(id), indexFile), b); err != nil {
				return err
			}
			if syncDir(x.t.runDir(id)) != nil {
				x.t.unsynced = x.t.runDir(id) // it is written: the next Update syncs it first, or says why it cannot
				return nil                    // the old index may come back after a power loss: its record files stay
			}
		}
	}
	for id := range c.Indexes {
		x.t.sweep(x.runs[id].st)
	}
	return nil
}
