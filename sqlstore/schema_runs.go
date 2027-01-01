package sqlstore

import (
	"slices"

	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// runsTable: one row is one run, from its start to its end. The column state has the
// run's journal without its records. The other columns are what statements look for:
// most are written from the state in the same write, and some the journal does not
// know.
func runsTable() decl.Table {
	return decl.Table{
		Stem: tblRuns,
		Type: "Run",
		Cols: slices.Concat(runKeyCols(), runPlaceCols(), runPruneCols(), runWaitCols(), runLeaseCols(), runOriginCols()),
		Key:  decl.Keys("id"),
		Uniques: [][]string{
			// A key of a flow names one run at a time.
			decl.Keys("key_hash"),
		},
		Indexes: runIndexes(),
	}
}

// runKeyCols: which run it is, and its key.
func runKeyCols() []decl.Column {
	return []decl.Column{
		decl.Col("id", decl.Key),
		decl.Col("flow", decl.Name),
		// run_key is the key the run was started with, "" for none. It never
		// changes.
		decl.Col("run_key", decl.Text),
		// key_hash is the sha256 of the flow and the key while the key names
		// this run, so until the run ends, or for good when the key is kept;
		// else NULL. Its unique key lets no second run have the key.
		decl.Null("key_hash", decl.ID),
		// key_ref is the same hash for good, on every run that had a key: it
		// finds the latest run of a key that is free again.
		decl.Null("key_ref", decl.ID),
		// keep_key is 1 when the app asked for KeepKey, library when the
		// library made the key. With either, key_hash stays after the end.
		decl.Col("keep_key", decl.Int),
		decl.Col("library", decl.Int),
	}
}

// runPlaceCols: where the run stands among the others.
func runPlaceCols() []decl.Column {
	return []decl.Column{
		decl.Col("status", decl.Short),
		decl.Col("pin", decl.Int),
		decl.Col("queue", decl.Name),
		// rank is the priority times -1, so the order of the claim (higher
		// priority first, then due first) reads an index one way.
		decl.Col("rank", decl.Int),
		// paused is 1 while a pause covers the run's queue or flow. It is on
		// the row, so a claim reads no other table.
		decl.Col("paused", decl.Int),
	}
}

// runPruneCols: what a prune asks of the run.
func runPruneCols() []decl.Column {
	return []decl.Column{
		// prune_wait is 1 on an ended run whose parent, or the run it undid
		// an effect of, is still there, and on the row of a kept key while the run that made it is still there.
		// Prune passed over it, and reads it again only when that other run is
		// pruned (goneTable). A greater number is the time until which a run that is too
		// large to prune is put off (putOffRun), or when an undo last began on a run that had
		// ended before (RunState.AgesFrom). Any write of the run sets it anew. Else NULL.
		decl.Null("prune_wait", decl.Int),
		// old_gen is when the oldest generation that is not pruned yet ended,
		// of a run that is still live; NULL when it has none. A prune reads
		// only the runs that have one.
		decl.Null("old_gen", decl.Int),
		// let_go is 1 on an ended run whose parent has pruned the generation
		// that started it, and on a child of such a run when that was pruned:
		// Prune then takes it as a run without a parent. Else NULL.
		decl.Null("let_go", decl.Int),
		// made_by is the run whose call or body started this one
		// (backend.NewRun.MadeBy). key_until is when that run ended, written
		// when it is pruned: a kept key lives as long after it.
		decl.Null("made_by", decl.Key),
		decl.Null("key_until", decl.Int),
	}
}

// runWaitCols: the full limit key the run waits for, and who may take it.
func runWaitCols() []decl.Column {
	return []decl.Column{
		// blocked is the hash of the full limit key the run waits for. While
		// that key is full the run is out of the claim's index. A claim that
		// takes the run clears it.
		decl.Null("blocked", decl.ID),
		// woken is the key whose free slot a claimed run was woken for. Its
		// admission clears it, or the write that ends the claim; either then
		// wakes the next waiter if the slot is still free (wakeBlocked).
		decl.Null("woken", decl.ID),
		// part is a hash of the queue, the needs, the flow and the pin: a
		// worker that can claim one run of a part can claim them all. A freed
		// slot wakes the first waiters of each part.
		decl.Col("part", decl.ID),
		// calls counts the run's saved calls, so MoveMatching finds the runs
		// that saved none without reading a history.
		decl.Col("calls", decl.Int),
		// recheck_at is when a run may be claimed again though its key is
		// still full: room may have come that the store does not see, or the
		// run's own timeout is over (backend.Admission.AskAgainAt). NULL when
		// only a free slot or a new stored cap helps it.
		decl.Null("recheck_at", decl.Int),
		// timeout_from is what the run's whole-run timeout counts from
		// (journal.StateAttempt.TimeoutFrom), so that a refusal can give each run
		// it sets aside its own recheck_at without reading the states.
		decl.Col("timeout_from", decl.Int),
		// outside is how many slots of the blocked key were held outside this
		// engine (HeldOutside) when the run was refused. The key is full for
		// this run while these and the slots held here reach the cap.
		decl.Col("outside", decl.Int),
		// needs is what a worker must have to open the run: the scheme of the
		// key hashes, and the keys of NeedsKey, sorted, one on a line. "" when
		// any worker can. A claim passes over a value its worker does not have
		// without reading the rows.
		decl.Col("needs", decl.Text),
	}
}

// runLeaseCols: when the run may be claimed, who has it, and what it holds.
func runLeaseCols() []decl.Column {
	return []decl.Column{
		// wake_at is when the run's own state makes it due: the due time of a
		// queued run or of a waiting one with a deadline, the end of the lease
		// of a running one. NULL when only a signal or a person can. claim_at
		// is wake_at when nothing holds the run back (claimTimes has the
		// rule): a claim reads only its index.
		decl.Null("wake_at", decl.Int),
		decl.Null("claim_at", decl.Int),
		// due_at is the run's own due time (journal.RunState.DueAt), NULL when
		// it has none: what Versions reports of a run that is not running.
		decl.Null("due_at", decl.Int),
		// lease_until is the end of the current lease on the database's clock, 0
		// when there is none.
		decl.Col("lease_until", decl.Int),
		// token is the number of the lease (journal.RunState.Token). A write
		// under a lease locks the row and compares it, so a worker that lost
		// its lease writes nothing.
		decl.Col("token", decl.Int),
		decl.Null("holder", decl.Name),
		// holds is how many limit slots the run holds (run_limits.held).
		decl.Col("holds", decl.Int),
		// named is 0 on a run that never named a limit key, else namedOnce or
		// namedStale. A later release may leave the limit rows of a run with a
		// 0 alone, but only if every release before it wrote the column.
		decl.Col("named", decl.Int),
		decl.Col("cancel_asked", decl.Int),
		// dead_at is the end of the lease of a running run that was asked to
		// cancel, else NULL. After it any claim ends the run, whatever flows
		// it serves, and moves the time on while it works on it (endDead). It
		// is heldDown on a run below such a one while its own children are
		// cancelled first: no claim takes that run, and none ends it alone.
		decl.Null("dead_at", decl.Int),
	}
}

// runOriginCols: where the run came from, when it ended, and its state.
func runOriginCols() []decl.Column {
	return []decl.Column{
		decl.Null("parent", decl.Key),
		// undo_of is the run this one undid an effect of
		// (journal.BeginRequest.UndoOf), NULL for any other run.
		decl.Null("undo_of", decl.Key),
		decl.Col("source", decl.Text),
		decl.Col("tick", decl.Int),
		decl.Col("created_at", decl.Int),
		decl.Col("ended_at", decl.Int),
		// pruned is 1 when the run was pruned and only its kept key is left:
		// the records are gone, and the state is the little of prunedState.
		// status is still the one it ended with.
		decl.Col("pruned", decl.Int),
		decl.Col("state", decl.Blob),
	}
}

// runIndexes: each names the read it is for. One that begins with a column that may be NULL
// has only the rows with a value. Else an app that runs ANALYZE on its SQLite file before any
// run has a parent, say, gets statistics in which all runs have the same one, and SQLite then
// reads all runs to find the children of one.
func runIndexes() []decl.Index {
	return []decl.Index{
		// The latest run of a key, also after the key is free again.
		decl.Ix("key_ref", "created_at", "id").Where("key_ref"),
		// The claim: for a queue, a needs value and a flow, the runs it may
		// take, by priority, pin and due time. It looks up the values it
		// serves one by one and reads one range for each, so rows that are not
		// due (leased, delayed), or of a flow it does not serve, are never read.
		// Ended runs are not in it, nor are those that only a signal makes due.
		decl.Ix("queue", "needs", "flow", "rank", "pin", "claim_at", "id").Where("claim_at"),
		// Versions: the runs that have not ended, by flow and pin. The status
		// comes first, so ended runs are never read, and the two times are in it, so
		// the row of a sleeping run is not read either.
		decl.Ix("status", "flow", "pin", "id", "wake_at", "due_at"),
		// A pause of a queue: its runs that have not ended.
		decl.Ix("queue", "status"),
		// The first waiters of a limit key in each part, in the order of the
		// claim, without the paused ones (wakeBlocked).
		decl.Ix("blocked", "paused", "part", "rank", "wake_at", "id").Where("blocked"),
		// The runs claimed for a slot of a key and not admitted yet
		// (wakeBlocked counts them). They are few, so the index has no others.
		decl.Ix("woken", "part").Where("woken"),
		// The runs any claim ends (endDead).
		decl.Ix("dead_at", "id").Where("dead_at"),
		// The children of a run, and those that wait for it to be pruned.
		decl.Ix("parent", "prune_wait", "id").Where("parent"),
		// The undo runs of a run that wait for it to be pruned.
		decl.Ix("undo_of", "prune_wait", "id").Where("undo_of"),
		// The runs a pruned run made that have no key_until yet.
		decl.Ix("made_by", "key_until", "id").Where("made_by"),
		// Prune: ended runs, first ended first, for each status. Left out of
		// what it reads are the kept keys whose run is pruned already, and the
		// runs that wait for another one to go. It does not begin with pruned,
		// which is 0 for nearly every run: SQLite, which has no statistics, takes an
		// index that does for any read with "pruned = 0" beside the condition that
		// finds its few runs, and walks all of them.
		decl.Ix("status", "pruned", "prune_wait", "ended_at", "id"),
		// Prune: the live runs with old generations, oldest first.
		decl.Ix("old_gen", "id").Where("old_gen"),
	}
}

// recordsTable: one row is one version of one record of a run: a call, a kept signal,
// or what an earlier attempt left. rev numbers the versions within the run, and none
// comes twice. A write adds the versions it made and deletes those they replace, so a
// long history costs one row for each call, not a rewrite of the run.
func recordsTable() decl.Table {
	return decl.Table{
		Stem: tblRecords,
		Type: "Record",
		Cols: []decl.Column{
			decl.Col("run", decl.Key),
			decl.Col("rev", decl.Int),
			decl.Col("data", decl.Blob),
		},
		Key: decl.Keys("run", "rev"),
	}
}

// labelsTable: one row is one label of a run, written when the run is created: labels
// never change. Its index finds the runs with a label without reading the others.
func labelsTable() decl.Table {
	return decl.Table{
		Stem: tblLabels,
		Type: "RunLabel",
		Cols: []decl.Column{
			decl.Col("run", decl.Key),
			decl.Col("name", decl.Text),
			decl.Col("value", decl.Text),
		},
		Key:     decl.Keys("run", "name"),
		Indexes: []decl.Index{decl.Ix("name", "value", "run")},
	}
}
