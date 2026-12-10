package sqlrecorder

// labelsTable is wf_rec_labels: one row is one label (key and value) of a
// recorded run, so a label filter reads an index; runs.labels is the
// run's whole set.
func labelsTable(dialect Dialect) tableDef {
	return tableDef{
		name: tableLabels,
		typ:  "Label",
		cols: []columnDef{
			{"run_key", dialect.idType(keyWidth), notNull},
			{"k", dialect.idType(nameWidth), notNull},
			{"v", dialect.textType(), notNull},
		},
		// A run has one value per label key.
		key: []string{"run_key", "k"},
		indexes: []indexDef{
			// A label filter: the runs with a key and value (MySQL indexes
			// the first mysqlLabelPrefix characters of the value).
			indexDef{cols: []string{"k", "v"}, mysqlPrefix: map[string]int{"v": mysqlLabelPrefix}}.formerly("kv"),
		},
	}
}
