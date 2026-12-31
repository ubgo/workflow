package sqlstore

import (
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// The tables of the store. A time is a BIGINT of Unix nanoseconds, so no date type
// of an engine can move one. A unique key is there because a rule of the store
// rests on it, and its comment says which.

// The tables by their names without the prefix.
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

// stems is every one of them, for the "{stem}" of a statement (Store.sql).
var stems = []string{tblRuns, tblRecords, tblMeta, tblFlows, tblNodes, tblLimits, tblRunLimits, tblPauses, tblSchedules,
	tblBuckets, tblGroups, tblGroupParts, tblGroupEnds, tblGone, tblLabels}

// tables is every table Migrate creates, in order.
func tables() []decl.Table {
	return []decl.Table{runsTable(), recordsTable(), metaTable(), flowsTable(), nodesTable(), limitsTable(), runLimitsTable(),
		pausesTable(), schedulesTable(), bucketsTable(), groupsTable(), groupPartsTable(), groupEndsTable(), goneTable(), labelsTable()}
}

// metaTable has one row, id 1. On SQLite each change begins with an update of it: the
// transaction has the write lock before it reads anything, so no two of them wait for
// each other to turn a read into a write.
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

// flowsTable: one row is one flow. It has the flow's version setting (the mode, the
// current version, the ramp, and a revision that a change must name), the defaults of
// each version and the log of version changes, both as JSON.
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

// nodesTable: one row is one worker process that serves one flow: when it was last
// seen, and the versions it serves, as JSON.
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

// limitsTable: one row is one limit key, with its cap and how many slots of it runs
// hold. A write that takes a slot or gives one back changes held under the row's lock.
// A cap of 0 lets no run in; no_limit 1 lets every run in.
func limitsTable() decl.Table {
	return decl.Table{
		Stem: tblLimits,
		Type: "Limit",
		Cols: []decl.Column{
			// key_hash is the sha256 of the key, so a key of any length fits.
			decl.Col("key_hash", decl.ID),
			decl.Col("lkey", decl.Text),
			decl.Col("max_runs", decl.Int),
			decl.Col("no_limit", decl.Int),
			// by_code is 1 while the cap is the maximum a flow's LimitBy
			// declares: the next admission writes its own over it. It is 0 for a
			// cap that SetLimit stored or a MaxOf answered.
			decl.Col("by_code", decl.Int),
			decl.Col("held", decl.Int),
			// rewake is 1 when a freed slot was not offered to a waiter, since
			// another write had its row: the next claim offers the key's slots
			// again (finishWakes).
			decl.Col("rewake", decl.Int),
		},
		Key:     decl.Keys("key_hash"),
		Indexes: []decl.Index{decl.Ix("rewake")},
	}
}

// runLimitsTable: one row is one limit key that one run names (LimitBy): the cap it
// declares, whether the run gives its slot back while it waits, and whether it holds a
// slot now. live is 1 until the run ends, so counting a key's runs never reads those
// that are over.
func runLimitsTable() decl.Table {
	return decl.Table{
		Stem: tblRunLimits,
		Type: "RunLimit",
		Cols: []decl.Column{
			decl.Col("run", decl.Key),
			decl.Col("key_hash", decl.ID),
			decl.Col("lkey", decl.Text),
			decl.Col("max_runs", decl.Int),
			decl.Col("release_waiting", decl.Int),
			decl.Col("held", decl.Int),
			decl.Col("live", decl.Int), // SkipWhenFull counts only runs with a 1
		},
		Key:     decl.Keys("run", "key_hash"),
		Indexes: []decl.Index{decl.Ix("key_hash", "live", "held")},
	}
}

// pausesTable: one row is one pause, of a flow (queue is "") or of a queue (flow is "").
// SetPaused marks the runs it covers after that, in their paused column. at is when it
// began; below 0 it is over, and the runs are being marked.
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

// schedulesTable: one row is one schedule of a flow: its definition as JSON, the hash
// and the revision of the code that wrote it last, when it fires next, its last tick,
// and how many times its definition was written.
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
			decl.Null("last_run", decl.Key),
			decl.Col("writes", decl.Int),
		},
		Key:     decl.Keys("flow", "name"),
		Indexes: []decl.Index{decl.Ix("next_at")},
	}
}

// bucketsTable: one row is the leaky bucket of one rate limit: its level, the time
// up to which it has drained, and a time by which it is empty, for the prune (emptyBy).
// key_hash lets a key of any length be the primary key.
func bucketsTable() decl.Table {
	return decl.Table{
		Stem: tblBuckets,
		Type: "Bucket",
		Cols: []decl.Column{
			decl.Col("key_hash", decl.ID),
			decl.Col("bkey", decl.Text),
			decl.Col("level", decl.Float),
			decl.Col("at", decl.Int),
			decl.Col("empty_by", decl.Int),
		},
		Key:     decl.Keys("key_hash"),
		Indexes: []decl.Index{decl.Ix("empty_by")},
	}
}

// groupsTable: one row is one Spawn group that counts the ends of its children apart
// from the parent (journal.GroupTx): its size, into how many parts the count is split,
// how many of those are full, and whether an end closed the group. An end that fills a
// part locks this row, so exactly one end fills the last part and sends Done.
func groupsTable() decl.Table {
	return decl.Table{
		Stem: tblGroups,
		Type: "Group",
		Cols: []decl.Column{
			decl.Col("parent", decl.Key),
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

// groupPartsTable: one row is one part of a group: how many children it has, and how
// many of them ended. A child belongs to the part of its index modulo the number of
// parts. Its end locks that part alone, so the ends of a large group do not wait for
// one another on one row.
func groupPartsTable() decl.Table {
	return decl.Table{
		Stem: tblGroupParts,
		Type: "GroupPart",
		Cols: []decl.Column{
			decl.Col("parent", decl.Key),
			decl.Col("grp_hash", decl.ID),
			decl.Col("part", decl.Int),
			decl.Col("size", decl.Int),
			decl.Col("ended", decl.Int),
		},
		Key: decl.Keys("parent", "grp_hash", "part"),
	}
}

// groupEndsTable: one row is the end of one child of such a group. The primary key has
// room for one end per index, so an end never counts twice. src is the delivery id of
// the attempt that sent it.
func groupEndsTable() decl.Table {
	return decl.Table{
		Stem: tblGroupEnds,
		Type: "GroupEnd",
		Cols: []decl.Column{
			decl.Col("parent", decl.Key),
			decl.Col("grp_hash", decl.ID),
			decl.Col("idx", decl.Int),
			decl.Col("src", decl.Text),
			decl.Col("data", decl.Blob),
		},
		Key: decl.Keys("parent", "grp_hash", "idx"),
	}
}

// goneTable: one row is one pruned run that other runs still name: its children that
// wait to be pruned, and the runs it made. Prune tells them in short transactions and
// deletes the row last, so the next prune finishes what one cut off has begun.
func goneTable() decl.Table {
	return decl.Table{
		Stem: tblGone,
		Type: "Gone",
		Cols: []decl.Column{
			decl.Col("run", decl.Key),
			decl.Col("ended_at", decl.Int),
		},
		Key: decl.Keys("run"),
	}
}
