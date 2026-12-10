package sqlrecorder

// runsTable is wf_rec_runs: one row is one recorded run, under its key
// (recorder.KeyOf: its run id, or its scheduled id before it has one): where
// it came from, its status and outcome, its payload and output, its
// attempts and its times.
func runsTable(dialect Dialect) tableDef {
	return tableDef{
		name: tableRuns,
		typ:  "Run",
		cols: []columnDef{
			{"run_key", dialect.idType(keyWidth), primaryKey},
			{"run_id", dialect.idType(keyWidth), nullable},
			{"scheduled_id", dialect.idType(keyWidth), nullable},
			{"workflow", dialect.idType(nameWidth), notNull},
			{"queue", dialect.idType(nameWidth), notNull},
			{"tenant", dialect.idType(nameWidth), notNull},
			{"source", dialect.idType(sourceWidth), notNull},
			{"source_ref", dialect.idType(refWidth), notNull},
			{"status", dialect.idType(statusWidth), notNull},
			{"outcome", dialect.idType(statusWidth), notNull},
			{"outcome_note", dialect.textType(), notNull},
			{"outcome_set", dialect.intType(), notNull},
			{"error", dialect.textType(), notNull},
			{"failed_step", dialect.idType(nameWidth), notNull},
			{"labels", dialect.textType(), notNull},
			{"payload", dialect.blobType(), nullable},
			{"payload_size", dialect.intType(), notNull},
			{"output", dialect.blobType(), nullable},
			{"output_size", dialect.intType(), notNull},
			{"priority", dialect.intType(), notNull},
			{"attempts", dialect.intType(), notNull},
			{"attempt_errors", dialect.textType(), notNull},
			{"attempted_by", dialect.textType(), notNull},
			{"enqueued_at", dialect.intType(), notNull},
			{"started_at", dialect.intType(), notNull},
			{"finished_at", dialect.intType(), notNull},
			{"run_at", dialect.intType(), notNull},
			{"updated_at", dialect.intType(), notNull},
			// checked_at is when the Reconciler last compared the record with
			// the client (RunRecord.CheckedAt); stale is 1 when it flagged
			// the run stale (RunRecord.Stale).
			{"checked_at", dialect.intType(), notNull},
			{"stale", dialect.intType(), notNull},
		},
		indexes: []indexDef{
			// A run id names one recorded run (NULL until the run has one).
			indexDef{cols: []string{"run_id"}, unique: true}.formerly("run_id"),
			// A scheduled id names one recorded run.
			indexDef{cols: []string{"scheduled_id"}, unique: true}.formerly("scheduled_id"),
			// The listing order: by enqueue time, then key.
			indexDef{cols: []string{"enqueued_at", "run_key"}}.formerly("enqueued"),
			// The workflow filter of a runs page, in listing order.
			indexDef{cols: []string{"workflow", "enqueued_at"}}.formerly("workflow"),
			// The status filter of a runs page, in listing order.
			indexDef{cols: []string{"status", "enqueued_at"}}.formerly("status"),
			// The tenant filter of a runs page, in listing order.
			indexDef{cols: []string{"tenant", "enqueued_at"}}.formerly("tenant"),
			// The source filter of a runs page, in listing order.
			indexDef{cols: []string{"source", "enqueued_at"}}.formerly("source"),
			// Pending's order: the unfinished runs, least recently checked first.
			indexDef{cols: []string{"status", "checked_at"}}.formerly("pending"),
			// The retention scan of finished runs.
			indexDef{cols: []string{"finished_at"}}.formerly("finished"),
		},
	}
}
