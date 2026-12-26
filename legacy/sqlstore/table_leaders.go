package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// leadersTable is wf_leaders: one row is one leader lease (LeaderElector): who
// holds the role, until when, and its term.
func leadersTable() table {
	return decl.Table{
		Stem: tblLeaders,
		Type: "Leader",
		Cols: []decl.Column{
			decl.Col("name", decl.Name),
			decl.Col("holder", decl.Name),
			decl.Col("lease_until", decl.Int),
			decl.Col("term", decl.Int),
		},
		Key: decl.Keys("name"),
	}
}
