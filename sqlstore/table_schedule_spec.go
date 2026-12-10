package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// scheduleSpecTable is wf_schedule_specs: one row per schedule with a non-
// default setting: a seconds field, an active period, a run history bound; a
// schedule without a row uses the defaults.
func scheduleSpecTable() table {
	return decl.Table{
		Stem: tblScheduleSpec,
		Type: "ScheduleSpec",
		Was:  "schedule_spec",
		Cols: []decl.Column{
			decl.Col("schedule_id", decl.ID),
			decl.Col("seconds", decl.Int),
			decl.Col("active_from", decl.Int),
			decl.Col("active_until", decl.Int),
			decl.Col("keep_runs", decl.Int),
		},
		Key: decl.Keys("schedule_id"),
	}
}
