package sqlstore

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// runCols are the columns of a run's row that the state does not hold. They
// can be compared with ==.
type runCols struct {
	keepKey    bool
	library    bool
	queue      string
	priority   int64
	paused     bool
	blocked    string // the hash of the limit key the run waits for; "" none
	woken      string // the key the run was woken for, until the wake is passed on; "" none
	recheck    int64  // when a blocked run is claimable anyway (Admission.AskAgainAt); 0 none
	outside    int64  // the HeldOutside count of blocked at the refusal
	leaseUntil int64
	deadAt     int64 // see deadAt; 0 none
	holder     string
	holds      int64  // limit slots held
	named      bool   // the run named a limit key once
	stale      bool   // and its version or its generation is another since (namedStale)
	source     string // the schedule that started it; "" none
	tick       int64
	letGo      bool   // see journal.RunState.LetGo
	madeBy     string // the run whose call or body made this one; "" none
}

// rowRead is a run's row as it was read, so that a run which a transaction only
// looked at is not written back.
type rowRead struct {
	blob []byte
	cols runCols
}

// rowMeta is what a transaction knows of a run beside its state: the columns as
// they will be written, the row as it was read, and what this transaction did
// with it.
type rowMeta struct {
	runCols

	read    *rowRead         // nil once something was written, and for a run made here
	recs    map[int64][]byte // the record rows as read, by rev
	claimAt int64            // the claim_at column as read; 0 none

	// As last read or written.
	ended      bool   // the run had stopped (ended, failed, changed)
	wasBlocked string // blocked: a run that leaves a key's line lets the next one be woken (writeRow)
	pin        int    // with generation, tells whether the named keys are stale
	generation int
	token      int64 // as read

	created bool  // made by this transaction, not inserted yet
	peeked  bool  // read without a lock (lockSet)
	taken   bool  // leased by a claim, whose admission passes the wake on
	written []any // the columns this transaction last wrote, in runRow's order
}

// untouched reports whether the run would be written as it was read.
func (m *rowMeta) untouched(blob []byte) bool {
	return !m.created && !m.taken && m.read != nil && m.runCols == m.read.cols && bytes.Equal(blob, m.read.blob)
}

// The values of the named column beside 0 (tables.go).
const (
	namedOnce = 1
	// namedStale: a move, an upgrade or a new generation came since, so the keys
	// in the run's limit rows may not be its keys any more. Its next admission
	// names them again.
	namedStale = 2
)

// namedCol is the run's named column, as st is written.
func (m *rowMeta) namedCol(st *journal.RunState) int64 {
	m.stale = m.named && (m.stale || !m.created && (m.pin != st.Pin || m.generation != st.Generation))
	m.pin, m.generation = st.Pin, st.Generation
	switch {
	case m.stale:
		return namedStale
	case m.named:
		return namedOnce
	}
	return 0
}

// kept reports whether the run's key names it after it ends.
func (m *rowMeta) kept() bool { return m.keepKey || m.library }

// unblock forgets the full key the run's last admission was refused for: what
// the run names may have changed since, and only an admission can say.
func (m *rowMeta) unblock() { m.blocked, m.recheck, m.outside = "", 0, 0 }

// runRowCols is how many columns runRow has.
const runRowCols = 42

// rowVals are the columns of a run's row and their values, in the same order.
// The names are an array, which costs no allocation in a write of a run.
type rowVals struct {
	names [runRowCols]string
	vals  []any
	size  int // bytes of its state (keepRow)
}

func (r *rowVals) add(name string, val any) {
	r.names[len(r.vals)] = name
	r.vals = append(r.vals, val)
}

// insert is the statement that inserts the row.
func (r *rowVals) insert(table string) string {
	return "INSERT INTO " + table + " (" + strings.Join(r.names[:], ", ") + ") VALUES (" + marks(len(r.names)) + ")"
}

// update is the statement that writes the row whose key is the last column.
func (r *rowVals) update(table string) string {
	const key = runRowCols - 1
	return "UPDATE " + table + " SET " + strings.Join(r.names[:key], " = ?, ") + " = ? WHERE " + r.names[key] + " = ?"
}

// runRow is the row of a run as it is written. id is last (update).
func runRow(st *journal.RunState, m *rowMeta, at rowTimes, blob []byte) rowVals {
	r := rowVals{vals: make([]any, 0, runRowCols)}
	keyHash, keyRef := keyCols(st, m)
	needs := needsOf(st)
	var parent, oldGen, letGo, pruneWait any
	if st.Parent != nil {
		parent = string(st.Parent.Run)
	}
	if old := st.OldestGeneration(); !old.IsZero() && !st.Status.Stopped() {
		oldGen = nanos(old)
	}
	if from := st.AgesFrom(); st.Status.Ended() && from.After(st.Ended) { // an undo of it began later
		pruneWait = nanos(from)
	}
	if st.LetGo {
		letGo = 1
	}
	r.add("flow", st.Flow)
	r.add("run_key", st.Key)
	r.add("key_hash", keyHash)
	r.add("key_ref", keyRef)
	r.add("keep_key", boolInt(m.keepKey))
	r.add("library", boolInt(m.library))
	r.add("status", string(st.Status))
	r.add("pin", st.Pin)
	r.add("queue", m.queue)
	r.add("needs", needs)
	r.add("rank", -m.priority)
	r.add("paused", boolInt(m.paused))
	r.add("blocked", orNull(m.blocked))
	r.add("woken", orNull(m.woken))
	r.add("part", claimGroupOf(m.queue, needs, st.Flow, st.Pin))
	r.add("calls", len(st.Calls))
	r.add("made_by", orNull(m.madeBy))
	r.add("recheck_at", orNull(m.recheck))
	r.add("timeout_from", nanos(st.TimeoutFrom))
	r.add("outside", m.outside)
	r.add("wake_at", at.wake)
	r.add("claim_at", at.claim)
	r.add("due_at", dueAt(st))
	r.add("lease_until", m.leaseUntil)
	r.add("token", st.Token)
	r.add("holder", orNull(m.holder))
	r.add("holds", m.holds)
	r.add("named", m.namedCol(st))
	r.add("cancel_asked", boolInt(st.CancelAsked))
	r.add("dead_at", at.dead)
	r.add("parent", parent)
	r.add("undo_of", orNull(string(st.UndoOf)))
	r.add("source", m.source)
	r.add("tick", m.tick)
	r.add("created_at", nanos(st.Created))
	r.add("ended_at", nanos(st.Ended))
	r.add("pruned", 0)
	r.add("prune_wait", pruneWait)
	r.add("old_gen", oldGen)
	r.add("let_go", letGo)
	r.add("state", blob)
	r.add("id", string(st.Run))
	return r
}

// keyCols are the key_hash and key_ref columns of the run.
func keyCols(st *journal.RunState, m *rowMeta) (hash, ref any) {
	if st.Key == "" {
		return nil, nil
	}
	ref = hashKey(st.Flow, st.Key)
	// An operator holding a done run (to reset it) keeps its key: a new
	// run of the key beside the reset would be two runs of one key. A
	// cancelled run is final, so its key is free.
	if !st.Status.Ended() || m.kept() || st.Operator && st.Status == journal.RunDone {
		hash = ref
	}
	return hash, ref
}

// claimGroupOf names the group of runs one worker can claim alike.
func claimGroupOf(queue, needs, flow string, pin int) string {
	return hashKey(queue, needs, flow, strconv.Itoa(pin))
}

// sameCols reports whether a row's columns equal the ones last written.
func sameCols(a, b []any) bool {
	if a == nil || len(a) != len(b) {
		return false
	}
	for i := range a {
		x, xb := a[i].([]byte)
		y, yb := b[i].([]byte)
		switch {
		case xb || yb:
			if xb != yb || !bytes.Equal(x, y) {
				return false
			}
		case a[i] != b[i]:
			return false
		}
	}
	return true
}

// stateRow is the part of a RunRow its journal state holds: the one list
// of those fields, shared by every read (TestStateRowCarriesEveryField).
func stateRow(st *journal.RunState, records int) backend.RunRow {
	return backend.RunRow{
		ID:            st.Run,
		Flow:          st.Flow,
		Key:           st.Key,
		Status:        st.Status,
		Pin:           st.Pin,
		Version:       st.Version,
		PrevPin:       st.PrevPin,
		InputFP:       st.StartFP,
		KeyHash:       st.KeyHash,
		FirstInstance: st.FirstInstance,
		Instance:      st.Instance,
		Generation:    st.Generation,
		Attempt:       st.Attempt,
		Dry:           st.Dry,
		Labels:        st.Labels,
		DueAt:         st.DueAt,
		CancelAsked:   st.CancelAsked,
		BodyTries:     st.BodyTries,
		BodyDefinite:  st.BodyDefinite,
		BodyUnsure:    st.BodyUnsure,
		Declines:      st.Declines,
		NeedsKey:      st.NeedsKey,
		Waits:         st.Waits,
		Parent:        st.Parent,
		Output:        st.Output,
		OutputCodec:   st.OutputCodec,
		Err:           st.Err,
		Progress:      st.Progress,
		ProgressCodec: st.ProgressCodec,
		Records:       records,
		Created:       st.Created,
		Ended:         st.Ended,
		ChangedBy:     st.ChangedBy,
	}
}

// rowOf is a run's RunRow from its loaded state.
func rowOf(st *journal.RunState, m *rowMeta) backend.RunRow {
	r := stateRow(st, len(st.Calls)+len(st.Signals))
	r.KeepKey, r.LibraryKey, r.Queue, r.Priority = m.keepKey, m.library, m.queue, int(m.priority)
	r.Source, r.Tick = m.source, fromNanos(m.tick)
	if st.Status == journal.RunRunning {
		r.LeaseEnd, r.Node = fromNanos(m.leaseUntil), m.holder
	}
	return r
}

// rowCols are the columns a read of the runs table as r takes to build a RunRow
// (scanRow). The last is the text of the key the run waits for.
func (s *Store) rowCols() string {
	return `r.id, r.flow, r.run_key, r.keep_key, r.library, r.status, r.queue, r.rank,
	r.lease_until, r.holder, r.source, r.tick, r.pruned, r.state,
	(SELECT k.lkey FROM {limits} k WHERE k.key_hash = r.blocked)`
}

// scanRow reads one row of rowCols into a RunRow, from the state blob
// without its records.
func scanRow(sc scanner) (backend.RunRow, error) {
	var (
		r                    backend.RunRow
		id, status           string
		keep, lib, pr, lease int64
		tick, prio           int64
		holder, source, full sql.NullString
		blob                 []byte
		nums                 dbx.Numbers
	)
	if err := sc.Scan(&id, &r.Flow, &r.Key, nums.Into("keep_key", &keep), nums.Into("library", &lib), &status, &r.Queue, nums.Into("rank", &prio),
		nums.Into("lease_until", &lease), &holder, &source, nums.Into("tick", &tick), nums.Into("pruned", &pr), &blob, &full); err != nil {
		return r, err
	}
	r.ID, r.Status = workflow.RunID(id), journal.RunStatus(status)
	if err := nums.Take(); err != nil {
		return r, &unreadableError{run: r.ID, err: err}
	}
	if pr == 1 {
		var p prunedState
		if err := json.Unmarshal(blob, &p); err != nil {
			return r, &unreadableError{run: r.ID, err: fmt.Errorf("pruned: %w", err)}
		}
		return backend.RunRow{ID: r.ID, Flow: r.Flow, Key: r.Key, InputFP: p.InputFP, Status: r.Status}, nil
	}
	var c core
	if err := json.Unmarshal(blob, &c); err != nil {
		return r, &unreadableError{run: r.ID, err: err}
	}
	st := &c.State
	queue := r.Queue
	r = stateRow(st, len(c.Calls)+len(c.Signals))
	r.Queue, r.Priority, r.KeepKey, r.LibraryKey, r.Source, r.Tick = queue, int(-prio), keep == 1, lib == 1, source.String, fromNanos(tick)
	if st.Status == journal.RunRunning {
		r.LeaseEnd, r.Node = fromNanos(lease), holder.String
	}
	if st.Status == journal.RunQueued {
		r.FullKey = full.String
	}
	return r, nil
}

// needsOf is the run's needs column: what a worker must hold to open it
// (backend.ClaimRequest.Holds), sorted, one per line; "" when nothing.
func needsOf(st *journal.RunState) string {
	return strings.Join(backend.Needs(st.KeyHash, st.NeedsKey), "\n")
}
