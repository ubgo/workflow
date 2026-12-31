package sqlstore

import (
	"slices"

	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// runsTable: one row is one run, from its start to its end. The run's
// journal state (journal.RunState without its records) is the state blob;
// the columns beside it are what statements select on, written from the
// state in the same write, and what the backend keeps beside the state.
func runsTable() decl.Table {
	return decl.Table{
		Stem: tblRuns,
		Type: "Run",
		Cols: slices.Concat(runKeyCols(), runPlaceCols(), runPruneCols(), runWaitCols(), runLeaseCols(), runOriginCols()),
		Key:  decl.Keys("id"),
		Uniques: [][]string{
			// One run per key of a flow while the key names it.
			decl.Keys("key_hash"),
		},
		Indexes: runIndexes(),
	}
}

// runKeyCols: which run it is, and what its key names.
func runKeyCols() []decl.Column {
	return []decl.Column{
		decl.Col("id", decl.ID),
		decl.Col("flow", decl.Name),
		// run_key is the key the run was created with ("" for none),
		// never rewritten.
		decl.Col("run_key", decl.Text),
		// key_hash is sha256(flow, key) while the key names the run
		// (live, or kept), NULL otherwise: the table's unique key holds a
		// key exactly that long, whatever its length.
		decl.Null("key_hash", decl.ID),
		// key_ref is the same hash whenever the run has a key: the latest
		// run a key named, after the key is free again.
		decl.Null("key_ref", decl.ID),
		// keep_key: the author's key names the run for good (KeepKey);
		// library: the library made the key. Either keeps key_hash set
		// after the run ends.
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
		// rank is the priority negated, so the claim reads its index in
		// one direction: a higher priority first, then the oldest due.
		decl.Col("rank", decl.Int),
		// paused is 1 while a pause covers the run's queue or flow: the
		// pause state on the row, so a claim reads no other table (C5).
		decl.Col("paused", decl.Int),
	}
}

// runPruneCols: what a prune asks of the run.
func runPruneCols() []decl.Column {
	return []decl.Column{
		// prune_wait is 1 on a final run Prune passed over because its
		// parent's run exists, and on a kept key's row while the run that
		// made it exists. Prune's scans never read it again until that run
		// is pruned (goneTable) (6.9). Any write of the run clears it. NULL
		// otherwise.
		decl.Null("prune_wait", decl.Int),
		// old_gen is when the oldest generation of a live run that is not
		// pruned yet ended, NULL when there is none: a prune reads only the
		// runs that have something old.
		decl.Null("old_gen", decl.Int),
		// let_go is 1 on a final run whose parent has pruned the generation
		// that started it, and on a child of such a run that was pruned:
		// Prune takes it as a run without a parent. NULL otherwise.
		decl.Null("let_go", decl.Int),
		// made_by is the run whose call or body made this one
		// (backend.NewRun.MadeBy); key_until is when that run ended, set
		// once it is pruned: a kept key lives as long after it.
		decl.Null("made_by", decl.ID),
		decl.Null("key_until", decl.Int),
	}
}

// runWaitCols: the full limit key the run waits for, and who may take it.
func runWaitCols() []decl.Column {
	return []decl.Column{
		// blocked is the limit key hash the run last failed to win a slot
		// of; the next claim that takes the run clears it. While that key
		// is full the run is out of the claim index (C4).
		decl.Null("blocked", decl.ID),
		// woken is the key a claimed run was woken for (it was blocked on
		// it), until its admission or the write that ends the claim passes
		// the wake on (wakeBlocked).
		decl.Null("woken", decl.ID),
		// part names the group of runs one worker can claim alike: the
		// hash of the queue, the needs, the flow and the pin. A freed slot
		// wakes the first waiters of each part.
		decl.Col("part", decl.ID),
		// calls counts the run's saved calls, so MoveMatching finds the
		// runs that saved none without reading a history.
		decl.Col("calls", decl.Int),
		// recheck_at: a run refused while its key's cap comes from a
		// MaxOf is claimable again at this time even while the key is
		// full (backend.Admission.RecheckAt); NULL when it waits only for
		// a slot or a new stored cap.
		decl.Null("recheck_at", decl.Int),
		// outside: the holders outside this engine (HeldOutside) the
		// refusal counted on blocked; the key stays full for the run
		// until its slots held here and these reach the cap.
		decl.Col("outside", decl.Int),
		// needs is what a worker must hold to open the run: the key hash
		// scheme and the keys of NeedsKey, sorted and joined by a
		// newline; "" for a run any worker opens. The claim skips a
		// needs value the worker does not hold before reading its rows.
		decl.Col("needs", decl.Text),
	}
}

// runLeaseCols: when the run may be claimed, who has it, and what it holds.
func runLeaseCols() []decl.Column {
	return []decl.Column{
		// wake_at is when the run's state makes it claimable: the due time
		// of a queued run or of a waiting one with a deadline, the lease
		// end of a running one, NULL when only a signal or a person makes
		// it due. claim_at is wake_at while nothing holds the run back
		// (paused, waiting for a full key), else NULL: the claim reads
		// only its index. It is NULL beside a dead_at too, whose run is
		// ended and never handed out.
		decl.Null("wake_at", decl.Int),
		decl.Null("claim_at", decl.Int),
		// due_at is the run's own due time (journal.RunState.DueAt),
		// NULL when it has none. wake_at says whether a run is due;
		// due_at is the time Versions reports for it, the same for a run
		// whose lease ended as for one never claimed.
		decl.Null("due_at", decl.Int),
		// lease_until is the end of the current lease on the database's
		// clock (C2); 0 when none.
		decl.Col("lease_until", decl.Int),
		// token is the lease token (journal.RunState.Token): every write
		// under a lease locks the row and compares it (C1).
		decl.Col("token", decl.Int),
		decl.Null("holder", decl.Name),
		// holds counts the limit slots the run holds (run_limits.held).
		decl.Col("holds", decl.Int),
		// named is 0 on a run that never named a limit key (else namedOnce or
		// namedStale). A later release leaves the limit rows of such a run
		// alone, and may only trust it if every release before it wrote it.
		decl.Col("named", decl.Int),
		decl.Col("cancel_asked", decl.Int),
		// dead_at is the lease's end of a running run that was asked to
		// cancel, NULL otherwise: past it the worker is dead, and any claim
		// ends the run, whatever that claim serves (endDead). A claim that
		// takes the run on moves it a little further, so one at a time does.
		// On a run below such a one it is heldDown while its children are
		// cancelled before it: no claim takes it, and none ends it alone.
		decl.Null("dead_at", decl.Int),
	}
}

// runOriginCols: where the run came from, when it ended, and its state.
func runOriginCols() []decl.Column {
	return []decl.Column{
		decl.Null("parent", decl.ID),
		decl.Col("source", decl.Text),
		decl.Col("tick", decl.Int),
		decl.Col("created_at", decl.Int),
		decl.Col("ended_at", decl.Int),
		// pruned: the run was pruned and its key is kept; the state and
		// the records are gone but for prunedState, the status is its final one.
		decl.Col("pruned", decl.Int),
		decl.Col("state", decl.Blob),
	}
}

// runIndexes: each names the read it is for.
func runIndexes() []decl.Index {
	return []decl.Index{
		// Get by key after the key is free again: the key's latest run.
		decl.Ix("key_ref", "created_at", "id"),
		// The claim: per queue, needs value and flow, claimable runs by
		// priority, pin, then due time. The claim walks the distinct queues,
		// needs values and ranks of this index one probe each, and the
		// flows and pins it serves, and reads one range per part, so rows that
		// are not due (running under a lease, delayed, ended) or are of a
		// flow it does not serve are never scanned (C5, 6.9).
		decl.Ix("queue", "needs", "flow", "rank", "pin", "claim_at", "id"),
		// Versions: the runs not ended, per flow and pin, read by status
		// first so ended runs are never walked.
		decl.Ix("status", "flow", "pin", "id"),
		// A pause of a queue: its live runs.
		decl.Ix("queue", "status"),
		// The runs a limit key's freed slot makes due: its first waiters
		// of each part in the claim's order, past the paused ones
		// (wakeBlocked).
		decl.Ix("blocked", "paused", "part", "rank", "wake_at", "id"),
		// The runs claimed for a slot of a key and not admitted yet
		// (offersTaken): few at any moment, so the others are left out.
		decl.Ix("woken", "part").Where("woken"),
		// The runs any claim ends.
		decl.Ix("dead_at", "id"),
		// A parent's children, and the ones marked to wait for it.
		decl.Ix("parent", "prune_wait", "id"),
		// The runs a pruned run made, that do not know it yet.
		decl.Ix("made_by", "key_until", "id"),
		// Prune: final runs by end time, per pruned state and status, so
		// a prune walks neither the kept keys already pruned, nor failed
		// runs, nor the children that wait for their parent.
		decl.Ix("pruned", "status", "prune_wait", "ended_at", "id"),
		// Prune: the live runs with old generations, oldest first.
		decl.Ix("old_gen", "id"),
	}
}

// recordsTable: one row is one version of one record of a run (a call, a
// kept signal, or a record an earlier attempt left in the history), named
// by its rev, which no other version of any record of the run has. A write
// inserts the versions it made and deletes the ones it replaced; it never
// rewrites the rest, so a long history costs one row per call, not a
// rewrite of the whole run.
func recordsTable() decl.Table {
	return decl.Table{
		Stem: tblRecords,
		Type: "Record",
		Cols: []decl.Column{
			decl.Col("run", decl.ID),
			decl.Col("rev", decl.Int),
			decl.Col("data", decl.Blob),
		},
		Key: decl.Keys("run", "rev"),
	}
}

// labelsTable: one row is one label of a run, written when the run is
// created (labels never change after), so a query by label reads the runs
// that carry it through the index instead of every run (6.9).
func labelsTable() decl.Table {
	return decl.Table{
		Stem: tblLabels,
		Type: "RunLabel",
		Cols: []decl.Column{
			decl.Col("run", decl.ID),
			decl.Col("name", decl.Text),
			decl.Col("value", decl.Text),
		},
		Key:     decl.Keys("run", "name"),
		Indexes: []decl.Index{decl.Ix("name", "value", "run")},
	}
}
