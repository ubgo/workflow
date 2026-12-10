package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// locksTable is wf_locks: one row is one named counter or lock (the label
// index watermark among them).
func locksTable() table {
	return decl.Table{
		Stem: tblLocks,
		Type: "Lock",
		Cols: []decl.Column{
			decl.Col("name", decl.Name),
			decl.Col("n", decl.Int),
		},
		Key: decl.Keys("name"),
	}
}
