package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// stepsArchiveTable is wf_steps_archive: one row is the output of one
// succeeded step of an archived run.
func stepsArchiveTable() table {
	return decl.Table{
		Stem: tblStepsArchive,
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("name", decl.Name),
			decl.Null("out_data", decl.Blob),
		},
		Key: decl.Keys("run_id", "name"),
	}
}
