package sqlrecorder

// eventsTable is wf_rec_events: one row is one event a step attempt
// reported (a log line with its level and attributes), in its order.
func eventsTable(dialect Dialect) tableDef {
	return tableDef{
		name: tableEvents,
		typ:  "Event",
		cols: []columnDef{
			{"run_id", dialect.idType(keyWidth), notNull},
			{"step", dialect.idType(nameWidth), notNull},
			{"attempt", dialect.intType(), notNull},
			{"seq", dialect.intType(), notNull},
			{"message", dialect.textType(), notNull},
			{"level", dialect.intType(), notNull},
			{"attrs", dialect.textType(), notNull},
			{"at", dialect.intType(), notNull},
		},
		// An attempt's events, in order.
		key: []string{"run_id", "step", "attempt", "seq"},
	}
}
