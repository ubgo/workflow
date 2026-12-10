package sqlrecorder

// schemaTable is wf_rec_schema: one row is one SchemaVersion Migrate
// applied. The version is the key, so two Migrates racing to record it
// cannot both insert: the loser's duplicate is retried and finds the row.
func schemaTable(dialect Dialect) tableDef {
	return tableDef{
		name: tableSchema,
		cols: []columnDef{
			{"version", dialect.intType(), primaryKey},
		},
	}
}
