package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// scheduleMisfireTable is wf_schedule_misfires: one row is the misfire policy
// of a schedule whose workflow.Misfire is not the default; a schedule without
// a row uses the default.
func scheduleMisfireTable() table {
	return decl.Table{
		Stem: tblMisfire,
		Type: "ScheduleMisfire",
		Was:  "schedule_misfire",
		Cols: []decl.Column{
			decl.Col("schedule_id", decl.ID),
			decl.Col("policy", decl.Short),
			// within_ns is Misfire.Within (0: no limit); max_fires is
			// Misfire.Max.
			decl.Col("within_ns", decl.Int),
			decl.Col("max_fires", decl.Int),
		},
		Key: decl.Keys("schedule_id"),
	}
}
