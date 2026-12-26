package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// scheduleLastTable is wf_schedule_lasts: one row per schedule: its overlap
// policy, when it last fired (0: never) and the run that fire enqueued, moved
// by a compare-and-set so two fires cannot both start a run.
func scheduleLastTable() table {
	return decl.Table{
		Stem: tblScheduleLast,
		Type: "ScheduleLast",
		Was:  "schedule_last",
		Cols: []decl.Column{
			decl.Col("schedule_id", decl.ID),
			decl.Col("overlap", decl.Short),
			decl.Col("last_fire", decl.Int),
			decl.Col("last_run", decl.ID),
		},
		Key: decl.Keys("schedule_id"),
	}
}
