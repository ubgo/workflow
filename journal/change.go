package journal

import "context"

// Change is one run whose status a committed write changed. A
// write that can change a run's status answers every run it changed: a cancel
// ends its children, a child's end wakes its parent.
type Change struct {
	Run     RunID
	Flow    string
	Version int // its pin
	// Instance, Generation and Attempt are the run's as the write left it; for
	// a continue, those of the generation that ended.
	Instance            string
	Generation, Attempt int
	Was, Status         RunStatus   // before the write and after it, never equal but for a continue
	Err                 *SavedError // the saved form
	Next                string      // a continue: the next generation's instance
}

// ChangeOf returns the change of one run, and whether the list has it.
func ChangeOf(cs []Change, run RunID) (Change, bool) {
	for _, c := range cs {
		if c.Run == run {
			return c, true
		}
	}
	return Change{}, false
}

// change runs fn in the table's write and answers the status changes it
// committed: the one place the list is made. fn may run more than once (a
// serializable transaction); only the try that committed counts, and an error
// answers none.
func (s *Store) change(ctx context.Context, fn func(tx Tx) error) ([]Change, error) {
	var w *watchTx
	err := s.t.Update(ctx, func(tx Tx) error {
		w = &watchTx{Tx: tx, seen: map[RunID]int{}}
		return fn(w)
	})
	if err != nil || w == nil {
		return nil, err
	}
	return w.changes(), nil
}

// watchTx is a Tx that remembers how each run was when the write first
// loaded it.
type watchTx struct {
	Tx
	runs []before
	seen map[RunID]int
}

// before is a run as the write found it.
type before struct {
	st                  *RunState
	status              RunStatus
	instance            string
	generation, attempt int
	pin                 int
}

// Run implements Tx.
func (w *watchTx) Run(id RunID) (*RunState, error) {
	st, err := w.Tx.Run(id)
	if err != nil || st == nil {
		return st, err
	}
	if _, ok := w.seen[id]; !ok {
		w.seen[id] = len(w.runs)
		w.runs = append(w.runs, before{st: st, status: st.Status, instance: st.Instance, generation: st.Generation, attempt: st.Attempt, pin: st.Pin})
	}
	return st, nil
}

// changes compares each run with how it was. A run the write created is not
// listed (the caller of Create knows it), nor one it started a pass of: that
// pass tells it.
func (w *watchTx) changes() []Change {
	var out []Change
	for _, b := range w.runs {
		st := b.st
		c := Change{Run: st.Run, Flow: st.Flow, Version: st.Pin, Instance: st.Instance, Generation: st.Generation, Attempt: st.Attempt,
			Was: b.status, Status: st.Status}
		continued := st.Attempt == b.attempt && st.Generation > b.generation
		if st.Status == b.status && !continued || st.Status == RunRunning {
			continue
		}
		if st.Status == RunFailed || st.Status == RunChanged || st.Status == RunCancelled {
			c.Err = st.Err
		}
		if continued {
			c.Version = b.pin
			c.Instance = b.instance
			c.Generation = b.generation
			c.Next = st.Instance
		}
		out = append(out, c)
	}
	return out
}
