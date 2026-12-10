package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runVersionTable is wf_run_versions: one row is a run's Workflow.Version,
// never zero here (zero is no row).
func runVersionTable() table {
	return decl.Table{
		Stem: tblRunVersion,
		Type: "RunVersion",
		Was:  "run_version",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("version", decl.Int),
		},
		Key: decl.Keys("run_id"),
	}
}
