package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// stepErrTable is wf_step_errs: one row is the error of a step's last failed
// attempt that is retried, kept while the step waits on its backoff.
func stepErrTable() table {
	return decl.Table{
		Stem: tblStepErr,
		Type: "StepErr",
		Was:  "step_err",
		Cols: []decl.Column{
			decl.Col("step_id", decl.ID),
			decl.Col("err", decl.Text),
		},
		Key: decl.Keys("step_id"),
	}
}
