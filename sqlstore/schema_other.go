package sqlstore

import (
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// The tables, declared once. Times are BIGINT Unix nanoseconds (UTC by
// definition), so no engine's date type can shift a due time. Every unique
// key is a correctness guard, not business validation; the comment on each
// says what it guarantees.

// Table stems.
const (
	tblRuns       = "runs"
	tblRecords    = "records"
	tblMeta       = "meta"
	tblFlows      = "flows"
	tblNodes      = "flow_nodes"
	tblLimits     = "limits"
	tblRunLimits  = "run_limits"
	tblPauses     = "pauses"
	tblSchedules  = "schedules"
	tblBuckets    = "buckets"
	tblGroups     = "groups"
	tblGroupParts = "group_parts"
	tblGroupEnds  = "group_ends"
	tblGone       = "gone"
	tblLabels     = "run_labels"
)

// stems is every stem, for the "{stem}" of a statement (Store.sql).
var stems = []string{tblRuns, tblRecords, tblMeta, tblFlows, tblNodes, tblLimits, tblRunLimits, tblPauses, tblSchedules,
	tblBuckets, tblGroups, tblGroupParts, tblGroupEnds, tblGone, tblLabels}

// tables is every table Migrate creates, in order.
func tables() []decl.Table {
	return []decl.Table{runsTable(), recordsTable(), metaTable(), flowsTable(), nodesTable(), limitsTable(), runLimitsTable(),
		pausesTable(), schedulesTable(), bucketsTable(), groupsTable(), groupPartsTable(), groupEndsTable(), goneTable(), labelsTable()}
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

// flowsTable: one row is one flow: its version setting (fleet or set, the
// current and ramp versions, a revision for compare-and-set), each
// version's defaults and the log of version changes, both JSON.
func flowsTable() decl.Table {
	return decl.Table{
		Stem: tblFlows,
		Type: "Flow",
		Cols: []decl.Column{
			decl.Col("name", decl.Name),
			decl.Col("mode", decl.Short),
			decl.Col("current_v", decl.Int),
			decl.Col("ramp", decl.Int),
			decl.Col("ramp_pct", decl.Int),
			decl.Col("rev", decl.Int),
			decl.Col("live_within", decl.Int),
			decl.Col("defaults", decl.Text),
			decl.Col("vlog", decl.Text),
		},
		Key: decl.Keys("name"),
	}
}

// nodesTable: one row is one worker process serving one flow: when it last
// claimed or renewed, and the versions it serves (JSON).
func nodesTable() decl.Table {
	return decl.Table{
		Stem: tblNodes,
		Type: "FlowNode",
		Cols: []decl.Column{
			decl.Col("flow", decl.Name),
			decl.Col("node", decl.Name),
			decl.Col("seen", decl.Int),
			decl.Col("served", decl.Text),
		},
		Key: decl.Keys("flow", "node"),
	}
}

// limitsTable: one row is one limit key: its cap and how many slots runs
// hold now. Admission and the writes that give slots back change held in
// their own statements under the row's lock (C4); the cap is data (C8):
// max_runs 0 runs none, no_limit 1 every run (C13).
func limitsTable() decl.Table {
	return decl.Table{
		Stem: tblLimits,
		Type: "Limit",
		Cols: []decl.Column{
			// key_hash is sha256 of the key, so a key of any length fits.
			decl.Col("key_hash", decl.ID),
			decl.Col("lkey", decl.Text),
			decl.Col("max_runs", decl.Int),
			decl.Col("no_limit", decl.Int),
			// by_code is 1 while the cap is an admission's LimitBy maximum,
			// not one SetLimit or a MaxOf answer stored: the next admission's
			// maximum replaces it.
			decl.Col("by_code", decl.Int),
			decl.Col("held", decl.Int),
			// rewake is 1 after a freed slot passed over a waiter another write
			// held at that moment: the next claim wakes the key again
			// (finishWakes).
			decl.Col("rewake", decl.Int),
		},
		Key:     decl.Keys("key_hash"),
		Indexes: []decl.Index{decl.Ix("rewake")},
	}
}

// runLimitsTable: one row is one limit key a run names (LimitBy): its
// declared maximum, whether its slot is free while the run waits, and
// whether the run holds a slot of it now, and whether the run is live (not
// ended), so a key's count never reads the history of its ended runs.
func runLimitsTable() decl.Table {
	return decl.Table{
		Stem: tblRunLimits,
		Type: "RunLimit",
		Cols: []decl.Column{
			decl.Col("run", decl.ID),
			decl.Col("key_hash", decl.ID),
			decl.Col("lkey", decl.Text),
			decl.Col("max_runs", decl.Int),
			decl.Col("release_waiting", decl.Int),
			decl.Col("held", decl.Int),
			decl.Col("live", decl.Int), // 1 while the run has not stopped: SkipWhenFull counts only these
		},
		Key:     decl.Keys("run", "key_hash"),
		Indexes: []decl.Index{decl.Ix("key_hash", "live", "held")},
	}
}

// pausesTable: one row is one paused target, backend.PauseTarget as given:
// a flow (queue ""), or a queue (flow ""). A pause also sets the paused
// column of the runs it covers, in the same write.
func pausesTable() decl.Table {
	return decl.Table{
		Stem: tblPauses,
		Type: "Pause",
		Cols: []decl.Column{
			decl.Col("queue", decl.Name),
			decl.Col("flow", decl.Name),
			decl.Col("at", decl.Int),
		},
		Key: decl.Keys("queue", "flow"),
	}
}

// schedulesTable: one row is one schedule of a flow: its declaration
// (JSON), the hash and revision of the code that last wrote it, the next
// fire time and the last tick.
func schedulesTable() decl.Table {
	return decl.Table{
		Stem: tblSchedules,
		Type: "Schedule",
		Cols: []decl.Column{
			decl.Col("flow", decl.Name),
			decl.Col("name", decl.Name),
			decl.Col("def", decl.Text),
			decl.Col("hash", decl.Text),
			decl.Col("revision", decl.Int),
			decl.Col("next_at", decl.Int),
			decl.Col("paused", decl.Int),
			decl.Col("last_tick", decl.Int),
			decl.Null("last_run", decl.ID),
		},
		Key:     decl.Keys("flow", "name"),
		Indexes: []decl.Index{decl.Ix("next_at")},
	}
}

// bucketsTable: one row is one leaky bucket of a rate limit (Buckets): its
// level and the time it was last drained to. The key is hashed so a key of
// any length fits the primary key.
func bucketsTable() decl.Table {
	return decl.Table{
		Stem: tblBuckets,
		Type: "Bucket",
		Cols: []decl.Column{
			decl.Col("key_hash", decl.ID),
			decl.Col("bkey", decl.Text),
			decl.Col("level", decl.Float),
			decl.Col("at", decl.Int),
		},
		Key: decl.Keys("key_hash"),
	}
}

// groupsTable: one row is one Spawn group whose ends are kept apart from the
// parent (journal.GroupTx, design 6.13), named by the hash of the Spawn
// record's address: its size, over how many parts its ends are counted, how
// many of those parts are full, and whether an end closed it. Its lock
// orders the ends that fill a part, so the one that fills the last part is
// the one that sends Done.
func groupsTable() decl.Table {
	return decl.Table{
		Stem: tblGroups,
		Type: "Group",
		Cols: []decl.Column{
			decl.Col("parent", decl.ID),
			decl.Col("grp_hash", decl.ID),
			decl.Col("grp", decl.Text),
			decl.Col("size", decl.Int),
			decl.Col("parts", decl.Int),
			decl.Col("filled", decl.Int),
			decl.Col("closed", decl.Int),
		},
		Key: decl.Keys("parent", "grp_hash"),
	}
}

// groupPartsTable: one row counts the ends of one part of a group, the
// children whose index modulo the group's parts is part: how many children
// the part has and how many of them ended. An end locks its own part only,
// so the ends of a large fan-out do not queue on one row (design 6.13).
func groupPartsTable() decl.Table {
	return decl.Table{
		Stem: tblGroupParts,
		Type: "GroupPart",
		Cols: []decl.Column{
			decl.Col("parent", decl.ID),
			decl.Col("grp_hash", decl.ID),
			decl.Col("part", decl.Int),
			decl.Col("size", decl.Int),
			decl.Col("ended", decl.Int),
		},
		Key: decl.Keys("parent", "grp_hash", "part"),
	}
}

// groupEndsTable: one row is one child's end in a group kept apart. The key
// holds one end per index of a group, so an end counted twice is
// impossible; src is the delivery id of the child's attempt that sent it.
func groupEndsTable() decl.Table {
	return decl.Table{
		Stem: tblGroupEnds,
		Type: "GroupEnd",
		Cols: []decl.Column{
			decl.Col("parent", decl.ID),
			decl.Col("grp_hash", decl.ID),
			decl.Col("idx", decl.Int),
			decl.Col("src", decl.Text),
			decl.Col("data", decl.Blob),
		},
		Key: decl.Keys("parent", "grp_hash", "idx"),
	}
}

// goneTable: one row is one pruned run that others still point at: children
// marked to wait for it, and runs it made. Prune tells them in short
// transactions and deletes the row last, so a prune that is cut off is
// finished by the next.
func goneTable() decl.Table {
	return decl.Table{
		Stem: tblGone,
		Type: "Gone",
		Cols: []decl.Column{
			decl.Col("run", decl.ID),
			decl.Col("ended_at", decl.Int),
		},
		Key: decl.Keys("run"),
	}
}
