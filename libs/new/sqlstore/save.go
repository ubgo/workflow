package sqlstore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// save writes every run the transaction read or created. A run that
// stopped (failed, changed or ended) gives back every limit slot it held,
// whichever write stopped it; the runs waiting for those slots are made
// due last, after every row of the transaction is written.
func (x *sqlTx) save() error {
	if err := x.saveFrom(0); err != nil || len(x.locks.relock) > 0 {
		return err // asOne says which runs come first
	}
	return x.wakeBlocked()
}

// saveFrom writes the runs the transaction read or created from the i-th
// on: a Create of many runs writes each new run as it goes (a later run of
// the call finds its key) without writing the earlier ones again.
func (x *sqlTx) saveFrom(i int) error {
	if x.readOnly {
		return fmt.Errorf("%w: a read writes nothing", ErrInvalid)
	}
	for _, id := range x.order[i:] {
		st, m := x.runs[id], x.rows[id]
		if m.peeked {
			same, err := m.unchanged(st)
			if err != nil {
				return err
			}
			if !same {
				x.locks.relock = append(x.locks.relock, id)
			}
			continue
		}
		if st.Status.Stopped() && m.holds > 0 {
			if err := x.releaseAll(id); err != nil {
				return err
			}
		}
		if err := x.saveRun(st, m); err != nil {
			return err
		}
	}
	return x.flushRows()
}

// saveRun writes one run's row and the record rows that changed.
func (x *sqlTx) saveRun(st *journal.RunState, m *rowMeta) error {
	blob, recs, err := split(st)
	if err != nil {
		return err
	}
	if m.letGo = st.LetGo; m.untouched(blob) {
		if m.blocked != "" {
			x.limits.changed(m.blocked) // a freed slot may have passed over this row while it was held
		}
		return x.writeRecords(st.Run, m, recs) // a record may change in place, under its rev
	}
	m.read = nil
	created := m.created
	if !m.created && m.ended && !st.Status.Stopped() {
		// A resume or reset makes the run live again: a pause skips stopped
		// runs (SetPaused), so its paused column is read afresh.
		if m.paused, err = x.pausedFor(st.Flow, m.queue); err != nil {
			return err
		}
	}
	if err := x.writeRow(st, m, blob); err != nil {
		return err
	}
	if created {
		if err := x.writeLabels(st); err != nil {
			return err
		}
	}
	if ended := st.Status.Stopped(); !m.created && ended != m.ended {
		// the run stopped, or a resume or reset made it live again: its limit rows follow
		if m.named {
			if _, err := x.exec("UPDATE {run_limits} SET live = ? WHERE run = ?", boolInt(!ended), string(st.Run)); err != nil {
				return err
			}
		}
		m.ended = ended
		x.due = x.due || ended // who waits for its result looks at once
	}
	return x.writeRecords(st.Run, m, recs)
}

// writeRow inserts or updates the run row: the blob and the columns
// statements select on, written from the state in the same statement.
func (x *sqlTx) writeRow(st *journal.RunState, m *rowMeta, blob []byte) error {
	x.settleMeta(st, m)
	at := claimTimes(st, m)
	if c, ok := at.claim.(int64); ok && x.s.clock.dueBy(c) {
		x.due = true
	}
	row := runRow(st, m, at, blob)
	if !m.created && sameCols(m.written, row.vals) {
		return nil // written by this transaction already, unchanged since
	}
	var q string
	if m.created {
		q = row.insert(x.s.name(tblRuns))
	} else {
		q = row.update(x.s.name(tblRuns))
	}
	if x.together && !m.created {
		if err := x.keepRow(row, len(blob)); err != nil {
			return err
		}
	} else if _, err := x.exec(q, row.vals...); err != nil {
		// It may have waited for another start of its key. A child has not: every start of
		// its key first waits for its parent's row, before this statement.
		if big := (*bigWriteError)(nil); m.created && st.Parent == nil && errors.As(err, &big) {
			big.mayWait = true
		}
		return fmt.Errorf("sqlstore: write run %s: %w", st.Run, err)
	}
	if m.wasBlocked != "" && !m.taken {
		x.limits.changed(m.wasBlocked)
	}
	m.created, m.written, m.wasBlocked, m.taken = false, row.vals, m.blocked, false
	return nil
}

// settleMeta clears what the run no longer has in this state: a lease, a wait
// for a slot, a wake.
func (x *sqlTx) settleMeta(st *journal.RunState, m *rowMeta) {
	if st.Status != journal.RunRunning && !st.Operator {
		m.leaseUntil, m.holder = 0, ""
	}
	if st.Status.Stopped() { // a stopped run waits for no slot: it leaves the key's waiters
		m.blocked = ""
	}
	if m.blocked == "" {
		m.recheck, m.outside = 0, 0
	}
	if st.Status != journal.RunRunning { // the claim ended with no admission
		x.passWake(m)
	}
}

// writeRecords inserts the record versions the write made, rewrites one
// whose bytes changed, and deletes the versions no place holds any more.
func (x *sqlTx) writeRecords(run journal.RunID, m *rowMeta, recs map[int64]*journal.Stored) error {
	seen := make(map[int64]bool, len(recs))
	for rev, r := range recs {
		seen[rev] = true
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		old, had := m.recs[rev]
		switch {
		case !had:
			_, err = x.exec("INSERT INTO {records} (run, rev, data) VALUES (?, ?, ?)", string(run), rev, b)
		case !bytes.Equal(old, b):
			_, err = x.exec("UPDATE {records} SET data = ? WHERE run = ? AND rev = ?", b, string(run), rev)
		}
		if err != nil {
			return err
		}
		m.recs[rev] = b
	}
	for rev := range m.recs {
		if seen[rev] {
			continue
		}
		if _, err := x.exec("DELETE FROM {records} WHERE run = ? AND rev = ?", string(run), rev); err != nil {
			return err
		}
		delete(m.recs, rev)
	}
	return nil
}

// writeLabels writes a new run's labels to the label index.
func (x *sqlTx) writeLabels(st *journal.RunState) error {
	if len(st.Labels) == 0 {
		return nil
	}
	names := make([]string, 0, len(st.Labels))
	for k := range st.Labels {
		names = append(names, k)
	}
	slices.Sort(names)
	q := "INSERT INTO {run_labels} (run, name, value) VALUES (?, ?, ?)"
	for _, k := range names {
		if _, err := x.exec(q, string(st.Run), k, st.Labels[k]); err != nil {
			return fmt.Errorf("sqlstore: write label %q of run %s: %w", k, st.Run, err)
		}
	}
	return nil
}
