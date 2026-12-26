package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runForcedTable is wf_run_forceds: one row per run whose failure ForceFail
// wrote: the explicit flag behind workflow.ErrForced, never inferred from the
// error text.
func runForcedTable() table {
	return decl.Table{
		Stem: tblRunForced,
		Type: "RunForced",
		Was:  "run_forced",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
		},
		Key: decl.Keys("run_id"),
	}
}
