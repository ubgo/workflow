package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// stepExtTable is wf_step_exts: one row per step that has failed at least once:
// failures that were not releases (Attempts.Errors) and when its first attempt
// started (Attempts.First).
func stepExtTable() table {
	return decl.Table{
		Stem: tblStepExt,
		Type: "StepExt",
		Was:  "step_ext",
		Cols: []decl.Column{
			decl.Col("step_id", decl.ID),
			decl.Col("errors", decl.Int),
			decl.Col("first_at", decl.Int),
		},
		Key: decl.Keys("step_id"),
	}
}
