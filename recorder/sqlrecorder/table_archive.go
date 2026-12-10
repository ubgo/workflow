package sqlrecorder

// archiveTable is wf_rec_archives (WithArchiveTable): one row is one run
// Prune moved out of the hot tables, its whole record as JSON, keyed like
// wf_rec_runs. It is outside SchemaVersion: a later change to this table
// needs its own step.
func archiveTable(dialect Dialect) tableDef {
	return tableDef{
		name: tableArchive,
		typ:  "Archive",
		was:  formerTableArchive,
		cols: []columnDef{
			{"run_key", dialect.idType(keyWidth), primaryKey},
			{"run_id", dialect.idType(keyWidth), nullable},
			{"workflow", dialect.idType(nameWidth), notNull},
			{"tenant", dialect.idType(nameWidth), notNull},
			{"status", dialect.idType(statusWidth), notNull},
			// finished_at is the run's end, archived_at the store's clock at
			// the move; Unix nanoseconds like every other time column.
			{"finished_at", dialect.intType(), notNull},
			{"archived_at", dialect.intType(), notNull},
			// record is the recorder.RunRecord, steps and events included,
			// as JSON.
			{"record", dialect.textType(), notNull},
		},
		indexes: []indexDef{
			// An archived run by its run id.
			indexDef{cols: []string{"run_id"}}.formerly("run_id"),
			// ArchivedRuns' order (oldest finish first) and an app's own
			// trim by finished_at.
			indexDef{cols: []string{"finished_at", "run_key"}}.formerly("finished"),
			// ArchivedRuns' workflow filter, in its order.
			indexDef{cols: []string{"workflow", "finished_at"}}.formerly("workflow"),
		},
	}
}
