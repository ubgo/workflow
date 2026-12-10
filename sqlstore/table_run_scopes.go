package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runScopesTable is wf_run_scopes: one row is a run's key value under one
// scope of its workflow's scoped limit.
func runScopesTable() table {
	return decl.Table{
		Stem: tblRunScopes,
		Type: "RunScope",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("scope", decl.Name),
			decl.Col("lkey", decl.Name),
		},
		Key: decl.Keys("run_id", "scope"),
		Indexes: []decl.Index{
			// The runs holding one key of one scope (admission's count).
			decl.Ix("scope", "lkey").Formerly("bucket"),
		},
	}
}
