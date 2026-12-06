package sqlstore

import (
	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// The tables, declared once. Every table sqlstore and its stores keep is
// written here as it stands, and contrib/migrate's auto mode
// (contribute.go) compares these declarations with the live database and
// creates what is missing. The numbered migrations that built the same
// tables before auto mode are history only (legacy.go): a database they
// made is adopted as it is, and a fresh one is created in this shape
// directly.
//
// Times are BIGINT Unix nanoseconds (UTC by definition), so no engine's
// date type, precision or time-zone handling can shift a due time. Every
// unique key is a correctness guard, not business validation; the comment
// on each says what it guarantees. Side data lives in tables of their own
// keyed by the run, step or schedule, never in columns added to an older
// table, because an added column is something SQLite and MySQL cannot
// always take on a table with rows, and a table is.

// queueTables is every table of the queue's owner (MigrationOwner).
//
//ds:def id=sql-queuetables-k4w8dn2p owner=@khanakia stability=stable
func queueTables() []table {
	return []table{
		{Stem: tblRuns, Cols: []column{
			// seq orders runs first come, first served across nodes.
			serial("seq"),
			col("id", cID), null("scheduled_id", cID), col("workflow", cName), null("payload", cBlob), col("labels", cText),
			// idem_active holds the idempotency key while the run is not
			// terminal and NULL after, so the unique key below holds a key
			// exactly as long as Client.Enqueue documents.
			null("idem_active", cName),
			col("priority", cInt), col("bucket", cName), col("rate_keys", cText),
			// status is one of the run* constants (sqlstore.go).
			col("status", cShort), col("run_at", cInt),
			// sig_floor is the highest signal id when the run was enqueued:
			// the run takes only signals above it (the Signal look-back).
			col("sig_floor", cInt),
			col("created_at", cInt), col("finished_at", cInt), null("err", cText), null("fail_step", cName), null("fail_input", cBlob),
			null("fail_token", cID), col("fail_until", cInt), col("notified", cInt), col("notify_until", cInt), col("ver", cInt),
		}, Uniques: [][]string{keys("id"), keys("scheduled_id"), keys("workflow", "idem_active")},
			Indexes: []tableIndex{ix("status", "status", "workflow")}},
		{Stem: tblSteps, Cols: []column{
			col("id", cID), col("run_id", cID), col("run_seq", cInt), col("workflow", cName), col("name", cName),
			// status is one of the step* constants (sqlstore.go).
			col("status", cShort), null("in_data", cBlob), null("out_data", cBlob),
			// attempts counts executions started (StepInfo.Attempt);
			// failures counts attempts that returned an error, which is what
			// the retry policy is checked against.
			col("attempts", cInt), col("failures", cInt),
			// reclaims counts how often this attempt's lease expired and
			// another client took the step over (its worker died); past
			// WithMaxReclaims the attempt fails instead of running again.
			col("reclaims", cInt),
			// due is when a ready step may be claimed, when a sleep ends, or
			// when a wait expires (0: never).
			col("due", cInt), null("lease_token", cID), col("lease_until", cInt), col("priority", cInt),
			col("wait_event", cName), col("wait_key", cName),
		}, Key: keys("id"), Uniques: [][]string{keys("run_id", "name")},
			Indexes: []tableIndex{ix("claim", "status", "due"), ix("lease", "lease_token")}},
		{Stem: tblSignals, Cols: []column{
			serial("id"), col("name", cName), col("ev_key", cName), null("payload", cBlob), col("created_at", cInt),
		}, Indexes: []tableIndex{ix("match", "name", "ev_key")}},
		// One run never takes the same signal twice.
		{Stem: tblConsumed, Cols: []column{col("run_id", cID), col("signal_id", cInt)}, Key: keys("run_id", "signal_id")},
		{Stem: tblSchedules, Cols: []column{
			col("id", cID), col("workflow", cName), col("name", cName), col("cron", cName), col("location", cName),
			null("in_data", cBlob), col("labels", cText), col("next_fire", cInt), col("active", cInt), col("declared", cInt),
		}, Key: keys("id")},
		// One row per tick: the node whose insert wins fires it, so a tick
		// runs once however many nodes see it due.
		{Stem: tblTicks, Cols: []column{col("schedule_id", cID), col("fire_at", cInt), col("run_id", cID)}, Key: keys("schedule_id", "fire_at")},
		{Stem: tblLocks, Cols: []column{col("name", cName), col("n", cInt)}, Key: keys("name")},
		{Stem: tblStarts, Cols: []column{
			serial("id"), col("workflow", cName), col("lim", cInt), col("rkey", cName), col("started_at", cInt),
		}, Indexes: []tableIndex{ix("window", "workflow", "lim", "rkey", "started_at")}},
		{Stem: tblBatches, Cols: []column{
			// doc is the batch.State as JSON; ver is bumped first by every
			// Update, which is how Update locks the row (BatchStore).
			col("id", cName), col("doc", cText), col("ver", cInt),
			// finished is 1 once the batch is closed, so Unfinished and the
			// retention guard read an index, not every document.
			col("finished", cInt),
		}, Key: keys("id"), Indexes: []tableIndex{ix("open", "finished")}},
		// One misfire policy per schedule whose workflow.Misfire is not the
		// default; within_ns is Misfire.Within (0: no limit), max_fires
		// Misfire.Max.
		{Stem: tblMisfire, Cols: []column{
			col("schedule_id", cID), col("policy", cShort), col("within_ns", cInt), col("max_fires", cInt),
		}, Key: keys("schedule_id")},
		// One row per run, written with it: its queue (fixed at enqueue),
		// its idempotency key as given (RunRetrier takes it again from
		// here), Job.Retry as JSON (NULL: no override), when its first
		// attempt was claimed (0: none yet), and 1 when a step ended it with
		// workflow.Discard.
		{Stem: tblRunExt, Cols: []column{
			col("run_id", cID), col("queue", cName), null("idem_key", cName), null("retry", cText), col("started_at", cInt), col("discarded", cInt),
		}, Key: keys("run_id"), Indexes: []tableIndex{ix("queue", "queue")}},
		// One row per step that has failed at least once: failures that were
		// not releases (Attempts.Errors) and when its first attempt started
		// (Attempts.First).
		{Stem: tblStepExt, Cols: []column{col("step_id", cID), col("errors", cInt), col("first_at", cInt)}, Key: keys("step_id")},
		// One row per paused target (a pause* kind, pause.go, and the
		// workflow or queue name), so Pause is idempotent.
		{Stem: tblPauses, Cols: []column{col("kind", cShort), col("name", cName)}, Key: keys("kind", "name")},
		// One row per schedule that has windows (workflow.Windows as JSON)
		// or a pause.
		{Stem: tblScheduleExt, Cols: []column{col("schedule_id", cID), col("windows", cText), col("paused", cInt)}, Key: keys("schedule_id")},
		// The error of each step's last failed attempt that is retried.
		{Stem: tblStepErr, Cols: []column{col("step_id", cID), col("err", cText)}, Key: keys("step_id")},
		// The rest of a run's job chain as JSON (chainDoc); next_wf names the
		// next job's workflow once the run has succeeded and that workflow
		// was not registered on the client that finished it.
		{Stem: tblRunChain, Cols: []column{col("run_id", cID), col("chain", cText), col("next_wf", cName)},
			Key: keys("run_id"), Indexes: []tableIndex{ix("next", "next_wf")}},
		// The label index, one row per (key, value) of a run's Job.Labels,
		// each cut to labelIndexWidth characters (labels.go); runs.labels is
		// the exact copy. Not keyed (run_id, lkey): two long keys may share
		// their indexed prefix.
		{Stem: tblRunLabels, Cols: []column{col("run_id", cID), col("lkey", cName), col("lval", cName)},
			Key: keys("run_id", "lkey", "lval"), Indexes: []tableIndex{ix("kv", "lkey", "lval", "run_id")}},
		// One row per schedule: its overlap policy, when it last fired (0:
		// never) and the run that fire enqueued, moved by a compare-and-set
		// so two fires cannot both start a run.
		{Stem: tblScheduleLast, Cols: []column{
			col("schedule_id", cID), col("overlap", cShort), col("last_fire", cInt), col("last_run", cID),
		}, Key: keys("schedule_id")},
		// The bounded history of failed attempts of each run (RL-19).
		{Stem: tblAttemptErr, Cols: []column{
			serial("id"), col("run_id", cID), col("step", cName), col("attempt", cInt), col("err", cText), col("stack", cText), col("at", cInt),
		}, Indexes: []tableIndex{ix("run", "run_id", "id")}},
		// One row per run whose failure ForceFail wrote: the explicit flag
		// behind workflow.ErrForced, never inferred from the error text.
		{Stem: tblRunForced, Cols: []column{col("run_id", cID)}, Key: keys("run_id")},
		{Stem: tblLeaders, Cols: []column{col("name", cName), col("holder", cName), col("lease_until", cInt), col("term", cInt)}, Key: keys("name")},
		{Stem: tblRunsArchive, Cols: []column{
			col("id", cID), null("scheduled_id", cID), col("workflow", cName), col("status", cShort), col("labels", cText),
			null("payload", cBlob), null("err", cText), col("created_at", cInt), col("finished_at", cInt), col("archived_at", cInt),
		}, Key: keys("id"), Indexes: []tableIndex{ix("wf", "workflow", "finished_at")}},
		{Stem: tblStepsArchive, Cols: []column{col("run_id", cID), col("name", cName), null("out_data", cBlob)}, Key: keys("run_id", "name")},
		{Stem: tblRunInfo, Cols: []column{
			col("run_id", cID), col("tenant", cName), null("output", cBlob), col("has_output", cInt), null("progress", cText),
			col("nodes", cText), col("deadline", cInt), col("timeout", cShort),
		}, Key: keys("run_id"), Indexes: []tableIndex{ix("tenant", "tenant")}},
		{Stem: tblAttemptNode, Cols: []column{col("run_id", cID), col("step", cName), col("attempt", cInt), col("node", cName)},
			Key: keys("run_id", "step", "attempt")},
		{Stem: tblStepCancel, Cols: []column{col("step_id", cID)}, Key: keys("step_id")},
		{Stem: tblScheduleSpec, Cols: []column{
			col("schedule_id", cID), col("seconds", cInt), col("active_from", cInt), col("active_until", cInt), col("keep_runs", cInt),
		}, Key: keys("schedule_id")},
		{Stem: tblNodes, Cols: []column{
			col("id", cName), col("mode", cShort), col("queues", cText), col("workers", cInt), col("running", cInt),
			col("started_at", cInt), col("last_seen", cInt),
		}, Key: keys("id")},
		{Stem: tblScheduleTenant, Cols: []column{col("schedule_id", cID), col("tenant", cName)}, Key: keys("schedule_id")},
		// A run's Workflow.Version, never zero here (zero is no row).
		{Stem: tblRunVersion, Cols: []column{col("run_id", cID), col("version", cInt)}, Key: keys("run_id")},
		{Stem: tblFairKeys, Cols: []column{col("workflow", cName), col("fkey", cName), col("pass", cInt)}, Key: keys("workflow", "fkey")},
		{Stem: tblRunFair, Cols: []column{col("run_id", cID), col("workflow", cName), col("fair", cInt)},
			Key: keys("run_id"), Indexes: []tableIndex{ix("order", "workflow", "fair")}},
		{Stem: tblRunLimits, Cols: []column{col("run_id", cID), col("workflow", cName), col("lim", cInt), col("lkey", cName)},
			Key: keys("run_id", "lim"), Indexes: []tableIndex{ix("bucket", "workflow", "lim", "lkey")}},
		{Stem: tblRunHold, Cols: []column{col("run_id", cID), col("parked", cInt), col("n", cInt)},
			Key: keys("run_id"), Indexes: []tableIndex{ix("parked", "parked")}},
		{Stem: tblCheckpoints, Cols: []column{
			col("run_id", cID), col("step", cName), null("data", cBlob), col("saved_at", cInt), col("expires_at", cInt),
		}, Key: keys("run_id", "step")},
		{Stem: tblRunNext, Cols: []column{col("workflow", cName), col("ikey", cName), col("run_id", cID), col("run_at", cInt)},
			Key: keys("workflow", "ikey"), Indexes: []tableIndex{ix("run", "run_id")}},
		{Stem: tblScheduleKey, Cols: []column{col("schedule_id", cID), col("template", cText), col("on_held", cShort)}, Key: keys("schedule_id")},
		{Stem: tblRunScopes, Cols: []column{col("run_id", cID), col("scope", cName), col("lkey", cName)},
			Key: keys("run_id", "scope"), Indexes: []tableIndex{ix("bucket", "scope", "lkey")}},
	}
}

// uniqueTables is UniqueStore's: the lock per key, keyed by the SHA-256 of
// the key in hex so a key of any length fits every engine's index limit
// (the primary key is the lock itself, ADR-0003), and who holds it.
func uniqueTables() []table {
	return []table{
		{Stem: tblUnique, Cols: []column{col("key_hash", cID), col("ukey", cText), col("owner", cText), col("expires", cInt)},
			Key: keys("key_hash"), Indexes: []tableIndex{ix("expires", "expires")}},
		{Stem: tblUniqueHolder, Cols: []column{col("key_hash", cID), col("owner", cText), col("run_id", cID), col("scheduled_id", cID)},
			Key: keys("key_hash")},
	}
}

// debounceTables is DebounceStore's.
func debounceTables() []table {
	return []table{{Stem: tblDebounce, Cols: []column{
		col("key_hash", cID), col("dkey", cText), col("first_at", cInt), col("run_at", cInt), col("run_id", cName),
		col("scheduled_id", cName), col("ver", cInt),
	}, Key: keys("key_hash"), Indexes: []tableIndex{ix("run_at", "run_at")}}}
}

// outputTables is OutputStore's.
func outputTables() []table {
	return []table{{Stem: tblOutputs, Cols: []column{
		serial("id"), col("run_id", cID), col("step", cName), col("attempt", cInt), col("started_at", cInt),
		col("finished_at", cInt), col("body", cText), col("truncated", cInt), col("err", cText),
	}, Indexes: []tableIndex{ix("run", "run_id", "id"), ix("finished", "finished_at")}}}
}

// journalTables is JournalStore's (and PromiseStore's).
func journalTables() []table {
	return []table{{Stem: tblJournal, Cols: []column{col("run_id", cID), col("key_hash", cID), col("jkey", cText), col("val", cBlob)},
		Key: keys("run_id", "key_hash")}}
}

// bucketTables is BucketStore's.
//
//ds:def id=sql-buckettables-q8r3m5kd owner=@khanakia stability=stable
func bucketTables() []table {
	return []table{{Stem: tblBuckets, Cols: []column{
		col("key_hash", cID), col("bkey", cText), col("level", cName), col("at_ns", cInt), col("ver", cInt),
	}, Key: keys("key_hash")}}
}

// dataTables is DataStore's. Its key column was written without NOT NULL;
// a primary key implies it on Postgres and MySQL, and SQLite, which does
// not, keeps it nullable (keyColumnNullable).
func dataTables() []table {
	return []table{{Stem: tblData, Cols: []column{
		keyNoNotNull("key_hash", cID), col("kind", cShort), col("scope", cText), col("name", cText), col("val", cBlob), col("ver", cInt),
	}, Key: keys("key_hash")}}
}

// inboxTables is Inbox's, keyed as DataStore's is.
func inboxTables() []table {
	return []table{{Stem: tblInbox, Cols: []column{
		keyNoNotNull("key_hash", cID), col("consumer", cText), col("msg_id", cText), col("state", cShort), col("token", cID), col("until_ns", cInt),
	}, Key: keys("key_hash"), Indexes: []tableIndex{ix("until", "until_ns")}}}
}

// aggregateTables is AggregateStore's.
func aggregateTables() []table {
	return []table{
		{Stem: tblAggGroups, Cols: []column{col("group_hash", cID), col("gkey", cText), col("ver", cInt)}, Key: keys("group_hash")},
		{Stem: tblAggItems, Cols: []column{serial("id"), col("group_hash", cID), col("item", cBlob), col("at_ns", cInt)},
			Indexes: []tableIndex{ix("group_id", "group_hash", "id")}},
	}
}

// lineageTables is LineageStore's.
func lineageTables() []table {
	return []table{{Stem: tblLineage, Cols: []column{
		serial("id"), col("ident", cID), col("kind", cName), col("ds_hash", cID), col("dataset", cText), col("version", cText),
		col("run", cName), col("workflow", cText), col("step", cText), col("trig", cName), col("meta", cText), col("at_s", cInt), col("at_n", cInt),
	}, Uniques: [][]string{keys("ident")}, Indexes: []tableIndex{
		ix("dataset", "ds_hash", "kind", "at_s", "at_n", "id"), ix("run", "run", "at_s", "at_n", "id"), ix("trig", "trig", "ds_hash", "at_s", "at_n", "id"),
	}}}
}

// disableTables is DisableStore's.
func disableTables() []table {
	return []table{{Stem: tblDisabled, Cols: []column{
		col("key_hash", cID), col("dkey", cText), col("fails", cInt), col("disabled", cInt), col("tripped", cInt), col("updated_at", cInt),
	}, Key: keys("key_hash")}}
}

// The declaration vocabulary, from internal/decl, which the outbox shares.
type (
	table      = decl.Table
	column     = decl.Column
	tableIndex = decl.Index
)

const (
	cID    = decl.ID
	cName  = decl.Name
	cShort = decl.Short
	cBlob  = decl.Blob
	cText  = decl.Text
	cInt   = decl.Int
)

var (
	col          = decl.Col
	null         = decl.Null
	serial       = decl.Serial
	keyNoNotNull = decl.KeyNoNotNull
	ix           = decl.Ix
	keys         = decl.Keys
)

// declBuilder builds this store's declarations: its engine, schema and
// prefix.
func (s *store) declBuilder() decl.Builder {
	return decl.Builder{Engine: s.engine, Schema: s.schema, Prefix: s.prefix}
}

// sqlTable is stem's table for this store: prefixed, and in the schema
// under WithSchema.
func (s *store) sqlTable(stem string) sqlb.Table { return s.declBuilder().Table(stem) }

// builds is every table of ts as its CREATE TABLE builder.
func (s *store) builds(ts []table) []migrate.Table { return s.declBuilder().Builds(ts) }
