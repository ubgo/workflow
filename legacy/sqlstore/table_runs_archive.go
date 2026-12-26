package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runsArchiveTable is wf_runs_archives: one row is one finished run moved out
// of wf_runs by Prune under WithArchiveTable; written once, never updated.
func runsArchiveTable() table {
	return decl.Table{
		Stem: tblRunsArchive,
		Type: "RunsArchive",
		Was:  "runs_archive",
		Cols: []decl.Column{
			decl.Col("id", decl.ID),
			decl.Null("scheduled_id", decl.ID),
			decl.Col("workflow", decl.Name),
			decl.Col("status", decl.Short),
			decl.Col("labels", decl.Text),
			decl.Null("payload", decl.Blob),
			decl.Null("err", decl.Text),
			decl.Col("created_at", decl.Int),
			decl.Col("finished_at", decl.Int),
			decl.Col("archived_at", decl.Int),
		},
		Key: decl.Keys("id"),
		Indexes: []decl.Index{
			// A workflow's archived runs, newest first.
			decl.Ix("workflow", "finished_at").Formerly("wf"),
		},
	}
}
