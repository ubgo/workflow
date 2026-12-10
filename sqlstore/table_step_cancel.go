package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// stepCancelTable is wf_step_cancel: one row is a running step CancelStep
// asked to stop; the node running it sees the row at its next lease renewal.
func stepCancelTable() table {
	return decl.Table{
		Stem: tblStepCancel,
		Cols: []decl.Column{
			decl.Col("step_id", decl.ID),
		},
		Key: decl.Keys("step_id"),
	}
}
