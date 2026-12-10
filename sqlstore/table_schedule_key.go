package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// scheduleKeyTable is wf_schedule_key: one row is a schedule's
// Schedule.IdempotencyKey template and its Schedule.OnHeld.
func scheduleKeyTable() table {
	return decl.Table{
		Stem: tblScheduleKey,
		Cols: []decl.Column{
			decl.Col("schedule_id", decl.ID),
			decl.Col("template", decl.Text),
			decl.Col("on_held", decl.Short),
		},
		Key: decl.Keys("schedule_id"),
	}
}
