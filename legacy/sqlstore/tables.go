package sqlstore

import (
	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// The tables, declared once, one file per table: table_<stem>.go holds a
// comment saying what one row is, the columns one per line in their real
// order with their kind (decl.ID, decl.Name, ...) and nullability
// (decl.Col, decl.Null), the key, and each unique key and index with the
// query or rule it serves. The names in those comments are the default
// prefix's (wf_); WithTablePrefix and WithSchema change only the prefix and
// the schema. The functions below hand each owner's tables to
// contrib/migrate's auto mode (contribute.go), which compares these
// declarations with the live database and creates what is missing, in the
// order listed. The numbered migrations that built the same tables before
// auto mode are history only (legacy.go): a database they made is adopted
// as it is, and a fresh one is created in this shape directly.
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
		runsTable(),
		stepsTable(),
		signalsTable(),
		consumedTable(),
		schedulesTable(),
		ticksTable(),
		locksTable(),
		startsTable(),
		batchesTable(),
		scheduleMisfireTable(),
		runExtTable(),
		stepExtTable(),
		pausesTable(),
		scheduleExtTable(),
		stepErrTable(),
		runChainTable(),
		runLabelsTable(),
		scheduleLastTable(),
		attemptErrorsTable(),
		runForcedTable(),
		leadersTable(),
		runsArchiveTable(),
		stepsArchiveTable(),
		runInfoTable(),
		attemptErrNodeTable(),
		stepCancelTable(),
		scheduleSpecTable(),
		nodesTable(),
		scheduleTenantTable(),
		runVersionTable(),
		fairKeysTable(),
		runFairTable(),
		runLimitsTable(),
		runHoldTable(),
		checkpointsTable(),
		runNextTable(),
		scheduleKeyTable(),
		runScopesTable(),
	}
}

// uniqueTables is UniqueStore's.
func uniqueTables() []table {
	return []table{
		uniqueLocksTable(),
		uniqueHoldersTable(),
	}
}

// debounceTables is DebounceStore's.
func debounceTables() []table {
	return []table{
		debounceTable(),
	}
}

// outputTables is OutputStore's.
func outputTables() []table {
	return []table{
		outputsTable(),
	}
}

// journalTables is JournalStore's (and PromiseStore's).
func journalTables() []table {
	return []table{
		journalTable(),
	}
}

// bucketTables is BucketStore's.
//
//ds:def id=sql-buckettables-q8r3m5kd owner=@khanakia stability=stable
func bucketTables() []table {
	return []table{
		bucketsTable(),
	}
}

// dataTables is DataStore's.
func dataTables() []table {
	return []table{
		dataTable(),
	}
}

// inboxTables is Inbox's.
func inboxTables() []table {
	return []table{
		inboxTable(),
	}
}

// aggregateTables is AggregateStore's.
func aggregateTables() []table {
	return []table{
		aggregateGroupsTable(),
		aggregateItemsTable(),
	}
}

// lineageTables is LineageStore's.
func lineageTables() []table {
	return []table{
		lineageTable(),
	}
}

// disableTables is DisableStore's.
func disableTables() []table {
	return []table{
		disabledEndpointsTable(),
	}
}

// everyTable is every table any owner declares, so the store knows each
// one's former name (legacyNames).
func everyTable() []table {
	var out []table
	for _, ts := range [][]table{queueTables(), uniqueTables(), debounceTables(), outputTables(), journalTables(), bucketTables(),
		dataTables(), inboxTables(), aggregateTables(), lineageTables(), disableTables()} {
		out = append(out, ts...)
	}
	return out
}

// table is one declared table (internal/decl, which the outbox shares).
type table = decl.Table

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

// renames is every rename hint of ts (decl.Builder.Renames): a database made
// before the naming convention is renamed to these names in place on the next Migrate.
func (s *store) renames(ts []table) []migrate.Rename {
	var out []migrate.Rename
	b := s.declBuilder()
	for _, t := range ts {
		out = append(out, b.Renames(t)...)
	}
	return out
}

// sqlTableFormerly is stem's table under the name it had before the naming convention,
// for the text a one-time statement ran as (Statement.Formerly).
func (s *store) sqlTableFormerly(stem string) sqlb.Table {
	return s.declBuilder().Table(s.formerStems[stem])
}
