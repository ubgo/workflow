package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// dataTable is wf_data: one row is one DataStore value under its kind, scope
// and name.
func dataTable() table {
	return decl.Table{
		Stem: tblData,
		Type: "Data",
		Cols: []decl.Column{
			// key_hash was written without NOT NULL; a primary key implies it
			// on Postgres and MySQL, and SQLite, which does not, keeps it
			// nullable (decl.KeyNoNotNull).
			decl.KeyNoNotNull("key_hash", decl.ID),
			decl.Col("kind", decl.Short),
			decl.Col("scope", decl.Text),
			decl.Col("name", decl.Text),
			decl.Col("val", decl.Blob),
			decl.Col("ver", decl.Int),
		},
		Key: decl.Keys("key_hash"),
	}
}
