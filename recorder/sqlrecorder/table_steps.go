package sqlrecorder

// stepsTable is wf_rec_steps: one row is one attempt of one step of a run:
// its status, input and output, error and stack, the node that ran it and
// its times.
func stepsTable(dialect Dialect) tableDef {
	return tableDef{
		name: tableSteps,
		typ:  "Step",
		cols: []columnDef{
			{"run_id", dialect.idType(keyWidth), notNull},
			{"step", dialect.idType(nameWidth), notNull},
			{"attempt", dialect.intType(), notNull},
			{"status", dialect.idType(statusWidth), notNull},
			{"input", dialect.blobType(), nullable},
			{"output", dialect.blobType(), nullable},
			{"input_size", dialect.intType(), notNull},
			{"output_size", dialect.intType(), notNull},
			{"error", dialect.textType(), notNull},
			{"stack", dialect.textType(), notNull},
			{"node", dialect.idType(nameWidth), notNull},
			{"started_at", dialect.intType(), notNull},
			{"finished_at", dialect.intType(), notNull},
		},
		// A run's attempts of one step, in order.
		key: []string{"run_id", "step", "attempt"},
	}
}
