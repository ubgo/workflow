package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// consumedTable is wf_consumed: one row is one signal a run has taken, so a
// run never takes the same signal twice.
func consumedTable() table {
	return decl.Table{
		Stem: tblConsumed,
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("signal_id", decl.Int),
		},
		Key: decl.Keys("run_id", "signal_id"),
	}
}
