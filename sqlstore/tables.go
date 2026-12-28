package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// The tables, declared once. Times are BIGINT Unix nanoseconds (UTC by
// definition), so no engine's date type can shift a due time. Every unique
// key is a correctness guard, not business validation; the comment on each
// says what it guarantees.

// Table stems.
const (
	tblRuns      = "runs"
	tblRecords   = "records"
	tblMeta      = "meta"
	tblLimits    = "limits"
	tblRunLimits = "run_limits"
	tblPauses    = "pauses"
)

// tables is every table Migrate creates, in order.
func tables() []decl.Table {
	return []decl.Table{runsTable(), recordsTable(), metaTable(), limitsTable(), runLimitsTable(), pausesTable()}
}

// runsTable: one row is one run, from its start to its end. The run's
// journal state (journal.RunState without its records) is the state blob;
// the columns beside it are what statements select on, written from the
// state in the same write.
func runsTable() decl.Table {
	return decl.Table{
		Stem: tblRuns,
		Type: "Run",
		Cols: []decl.Column{
			decl.Col("id", decl.ID),
			decl.Col("flow", decl.Name),
			// run_key is the key the run was created with ("" for none),
			// never rewritten.
			decl.Col("run_key", decl.Text),
			// key_hash is sha256(flow, key) while the key names the run
			// (live, or kept), NULL otherwise: the unique key below holds a
			// key exactly that long, whatever its length.
			decl.Null("key_hash", decl.ID),
			// keep_key is 1 when the key names the run for good (KeepKey, and
			// every key the library made), so key_hash stays set after it ends.
			decl.Col("keep_key", decl.Int),
			decl.Col("status", decl.Short),
			decl.Col("pin", decl.Int),
			decl.Col("queue", decl.Name),
			decl.Col("priority", decl.Int),
			// paused is 1 while a pause covers the run's queue or flow: the
			// pause state on the row, so a claim reads no other table (C5).
			decl.Col("paused", decl.Int),
			// claim_at is when the run can be claimed: the due time of a
			// queued run or of a waiting one with a deadline, the lease end of
			// a running one; NULL when nothing but a person or a signal makes
			// it due. The claim reads only this column's index (C5).
			decl.Null("claim_at", decl.Int),
			// lease_until is the end of the current lease on the database's
			// clock (C2); 0 when none.
			decl.Col("lease_until", decl.Int),
			// token is the lease token (journal.RunState.Token): every write
			// under a lease checks it in its statement (C1).
			decl.Col("token", decl.Int),
			decl.Null("holder", decl.Name),
			decl.Col("cancel_asked", decl.Int),
			decl.Null("parent", decl.ID),
			decl.Col("created_at", decl.Int),
			decl.Col("ended_at", decl.Int),
			decl.Col("state", decl.Blob),
		},
		Key: decl.Keys("id"),
		Uniques: [][]string{
			// One run per key of a flow while the key names it.
			decl.Keys("key_hash"),
		},
		Indexes: []decl.Index{
			// The claim: runnable runs of a queue, by priority, then due.
			decl.Ix("queue", "priority", "claim_at"),
			// Versions: live runs per flow and pin.
			decl.Ix("flow", "status", "pin"),
			// A parent's children.
			decl.Ix("parent"),
		},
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

// metaTable: one row, id 1. On SQLite every change starts by updating it,
// so a transaction takes the write lock before it reads anything and two
// never deadlock upgrading a read.
func metaTable() decl.Table {
	return decl.Table{
		Stem: tblMeta,
		Type: "Meta",
		Cols: []decl.Column{
			decl.Col("id", decl.Int),
			decl.Col("n", decl.Int),
		},
		Key: decl.Keys("id"),
	}
}

// limitsTable: one row is one limit key: its maximum and how many slots
// runs hold now. The claim and the settle change held in their own
// statements (C4); the maximum is data (C8), 0 meaning run none and -1 no
// limit (C13).
func limitsTable() decl.Table {
	return decl.Table{
		Stem: tblLimits,
		Type: "Limit",
		Cols: []decl.Column{
			// key_hash is sha256 of the key, so a key of any length fits.
			decl.Col("key_hash", decl.ID),
			decl.Col("lkey", decl.Text),
			decl.Col("max_runs", decl.Int),
			// source says who set max_runs: "set" (SetLimit), "of" (a MaxOf
			// answer) or "decl" (the LimitBy maximum of the first admission).
			decl.Col("source", decl.Short),
			decl.Col("held", decl.Int),
		},
		Key: decl.Keys("key_hash"),
	}
}

// runLimitsTable: one row is one slot a run holds: the settle that gives
// slots back finds them here.
func runLimitsTable() decl.Table {
	return decl.Table{
		Stem: tblRunLimits,
		Type: "RunLimit",
		Cols: []decl.Column{
			decl.Col("run", decl.ID),
			decl.Col("key_hash", decl.ID),
		},
		Key:     decl.Keys("run", "key_hash"),
		Indexes: []decl.Index{decl.Ix("key_hash")},
	}
}

// pausesTable: one row is one paused target, "queue:<name>" or
// "flow:<name>". A pause also sets the paused column of the runs it covers,
// in the same write.
func pausesTable() decl.Table {
	return decl.Table{
		Stem: tblPauses,
		Type: "Pause",
		Cols: []decl.Column{
			decl.Col("target", decl.Name),
			decl.Col("at", decl.Int),
		},
		Key: decl.Keys("target"),
	}
}
