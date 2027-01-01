package memory

import (
	"bytes"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// prunedRun is what a kept key still says of its run once the run is pruned:
// enough to answer a start of the key as the run itself did.
type prunedRun struct {
	flow, key string
	inputFP   string
	status    workflow.RunStatus
	madeBy    workflow.RunID
	ended     time.Time // its end, or that of the run that made it when later
}

// forgetKeys frees the kept keys of pruned runs that ended before the time;
// zero: none.
func (b *Backend) forgetKeys(before time.Time) {
	for id, p := range b.pruned {
		if !p.ended.Before(before) || b.runs[p.madeBy] != nil { // the run that made it may ask for it again
			continue
		}
		delete(b.pruned, id)
		if k := keyOf(p.flow, p.key); b.keys[k] == id {
			delete(b.keys, k)
		}
	}
}

// makerGone notes, on every run that a pruned run made, when that run ended. One of made
// that was pruned since is among the kept keys.
func (b *Backend) makerGone(made []workflow.RunID, ended time.Time) {
	for _, id := range made {
		if m := b.meta[id]; m != nil {
			m.keyUntil = ended
		} else if p, ok := b.pruned[id]; ok && p.ended.Before(ended) {
			p.ended = ended
			b.pruned[id] = p
		}
	}
}

// keyOf is one text for a name within a flow: a run's key in the key index, a
// schedule's name among the schedules.
func keyOf(flow, key string) string { return flow + "\x00" + key }

// holder is the run that holds a key now, and false when the key is free: a
// run that has not ended, a done run an operator holds for a reset, and the
// run of a kept key, ended or pruned. It is no pure lookup: it forgets
// that a key was lent to an operator's run (Backend.lent) once that is over.
func (b *Backend) holder(flow, key string) (workflow.RunID, bool) {
	k := keyOf(flow, key)
	if id, ok := b.lent[k]; ok {
		// a run another call cancelled meanwhile has ended, and its key is free
		if st := b.runs[id]; st != nil && b.operatorHolds(st) && st.Status != journal.RunCancelled {
			return id, true
		}
		delete(b.lent, k) // the lease ended: the key is as it was
	}
	id, ok := b.keys[k]
	if !ok {
		return "", false
	}
	st := b.runs[id]
	if st == nil {
		return id, true // pruned: only a kept key still names it
	}
	m := b.meta[id]
	return id, !st.Status.Ended() || m.keepKey || m.library
}

// byKey finds the run that holds a new run's key: done is true when one
// does, which the create returns. An author's key names the run of one start
// input, also once that run is pruned; a key the library made compares none.
func (b *Backend) byKey(nr backend.NewRun) (c backend.Created, done bool, err error) {
	id, ok := b.holder(nr.Flow, nr.Key)
	if !ok {
		return backend.Created{}, false, nil
	}
	c = backend.Created{ID: id, Existing: true}
	same := nr.LibraryKey
	if st := b.runs[id]; st != nil {
		c.Status = st.Status
		same = same || nr.InputFP == st.StartFP || bytes.Equal(nr.Input, st.StartInput)
	} else {
		p := b.pruned[id]
		c.Status, c.Pruned = p.status, true
		same = same || nr.InputFP == p.inputFP
	}
	if !same {
		return backend.Created{}, true, fmt.Errorf("%w (run %s)", journal.ErrKeyConflict, id)
	}
	return c, true, nil
}
