package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runInfoTable is wf_run_infos: one row per run: the facts the queue's own
// statements never read (tenant, result, progress, the nodes that ran it, its
// deadline and timeout).
func runInfoTable() table {
	return decl.Table{
		Stem: tblRunInfo,
		Type: "RunInfo",
		Was:  "run_info",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("tenant", decl.Name),
			decl.Null("output", decl.Blob),
			decl.Col("has_output", decl.Int),
			decl.Null("progress", decl.Text),
			decl.Col("nodes", decl.Text),
			decl.Col("deadline", decl.Int),
			decl.Col("timeout", decl.Short),
		},
		Key: decl.Keys("run_id"),
		Indexes: []decl.Index{
			// The tenant filter of run listings.
			decl.Ix("tenant").Formerly("tenant"),
		},
	}
}
