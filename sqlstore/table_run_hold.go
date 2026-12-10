package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runHoldTable is wf_run_hold: one row per admitted run of a workflow with a
// HoldWhileRunning key: whether it is parked.
func runHoldTable() table {
	return decl.Table{
		Stem: tblRunHold,
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("parked", decl.Int),
			decl.Col("n", decl.Int),
		},
		Key: decl.Keys("run_id"),
		Indexes: []decl.Index{
			// The parked runs.
			decl.Ix("parked", "parked"),
		},
	}
}
