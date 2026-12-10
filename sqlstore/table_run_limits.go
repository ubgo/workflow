package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runLimitsTable is wf_run_limits: one row is an admitted run's key value
// under one of its workflow's ConcurrencyLimits.
func runLimitsTable() table {
	return decl.Table{
		Stem: tblRunLimits,
		Type: "RunLimit",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("workflow", decl.Name),
			decl.Col("lim", decl.Int),
			decl.Col("lkey", decl.Name),
		},
		Key: decl.Keys("run_id", "lim"),
		Indexes: []decl.Index{
			// The runs holding one key of one limit (admission's count).
			decl.Ix("workflow", "lim", "lkey").Formerly("bucket"),
		},
	}
}
