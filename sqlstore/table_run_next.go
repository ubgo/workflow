package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runNextTable is wf_run_nexts: one row is the run pending behind one held key
// of a Workflow.Coalesce workflow.
func runNextTable() table {
	return decl.Table{
		Stem: tblRunNext,
		Type: "RunNext",
		Was:  "run_next",
		Cols: []decl.Column{
			decl.Col("workflow", decl.Name),
			decl.Col("ikey", decl.Name),
			decl.Col("run_id", decl.ID),
			decl.Col("run_at", decl.Int),
		},
		Key: decl.Keys("workflow", "ikey"),
		Indexes: []decl.Index{
			// The pending entry of a run, deleted when it starts or ends.
			decl.Ix("run_id").Formerly("run"),
		},
	}
}
