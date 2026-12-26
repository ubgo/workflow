package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// schedulesTable is wf_schedules: one row is one schedule: the workflow it
// starts, its cron and time zone, its input and labels and its next fire.
func schedulesTable() table {
	return decl.Table{
		Stem: tblSchedules,
		Type: "Schedule",
		Cols: []decl.Column{
			decl.Col("id", decl.ID),
			decl.Col("workflow", decl.Name),
			decl.Col("name", decl.Name),
			decl.Col("cron", decl.Name),
			decl.Col("location", decl.Name),
			decl.Null("in_data", decl.Blob),
			decl.Col("labels", decl.Text),
			decl.Col("next_fire", decl.Int),
			decl.Col("active", decl.Int),
			decl.Col("declared", decl.Int),
		},
		Key: decl.Keys("id"),
	}
}
