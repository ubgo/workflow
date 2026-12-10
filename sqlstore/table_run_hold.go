package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runHoldTable is wf_run_holds: one row per admitted run of a workflow with a
// HoldWhileRunning key: whether it is parked.
func runHoldTable() table {
	return decl.Table{
		Stem: tblRunHold,
		Type: "RunHold",
		Was:  "run_hold",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("parked", decl.Int),
			decl.Col("n", decl.Int),
		},
		Key: decl.Keys("run_id"),
		Indexes: []decl.Index{
			// The parked runs.
			decl.Ix("parked").Formerly("parked"),
		},
	}
}
