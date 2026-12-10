package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// uniqueHoldersTable is wf_unique_holders: one row is the run that holds one
// UniqueStore key, for middleware.UniqueWith's States and ReturnExisting.
func uniqueHoldersTable() table {
	return decl.Table{
		Stem: tblUniqueHolder,
		Type: "UniqueHolder",
		Cols: []decl.Column{
			decl.Col("key_hash", decl.ID),
			decl.Col("owner", decl.Text),
			decl.Col("run_id", decl.ID),
			decl.Col("scheduled_id", decl.ID),
		},
		Key: decl.Keys("key_hash"),
	}
}
