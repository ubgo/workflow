package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runFairTable is wf_run_fairs: one row is the start tag of one admitted round-
// robin run.
func runFairTable() table {
	return decl.Table{
		Stem: tblRunFair,
		Type: "RunFair",
		Was:  "run_fair",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("workflow", decl.Name),
			decl.Col("fair", decl.Int),
		},
		Key: decl.Keys("run_id"),
		Indexes: []decl.Index{
			// The claim's fair order: a workflow's runs by start tag.
			decl.Ix("workflow", "fair").Formerly("order"),
		},
	}
}
