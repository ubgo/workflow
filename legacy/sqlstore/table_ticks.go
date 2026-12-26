package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// ticksTable is wf_ticks: one row is one fire of a schedule; the node whose
// insert wins fires it, so a tick runs once however many nodes see it due.
func ticksTable() table {
	return decl.Table{
		Stem: tblTicks,
		Type: "Tick",
		Cols: []decl.Column{
			decl.Col("schedule_id", decl.ID),
			decl.Col("fire_at", decl.Int),
			decl.Col("run_id", decl.ID),
		},
		Key: decl.Keys("schedule_id", "fire_at"),
	}
}
