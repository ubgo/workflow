package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// scheduleExtTable is wf_schedule_ext: one row per schedule that has windows
// (workflow.Windows as JSON) or a pause.
func scheduleExtTable() table {
	return decl.Table{
		Stem: tblScheduleExt,
		Cols: []decl.Column{
			decl.Col("schedule_id", decl.ID),
			decl.Col("windows", decl.Text),
			decl.Col("paused", decl.Int),
		},
		Key: decl.Keys("schedule_id"),
	}
}
