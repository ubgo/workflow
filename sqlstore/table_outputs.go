package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// outputsTable is wf_outputs: one row is the captured output of one step
// attempt (OutputStore).
func outputsTable() table {
	return decl.Table{
		Stem: tblOutputs,
		Type: "Output",
		Cols: []decl.Column{
			// id orders a run's outputs and is the key.
			decl.Serial("id"),
			decl.Col("run_id", decl.ID),
			decl.Col("step", decl.Name),
			decl.Col("attempt", decl.Int),
			decl.Col("started_at", decl.Int),
			decl.Col("finished_at", decl.Int),
			decl.Col("body", decl.Text),
			decl.Col("truncated", decl.Int),
			decl.Col("err", decl.Text),
		},
		Indexes: []decl.Index{
			// A run's outputs, newest first, and their trim to
			// OutputLimits.PerRun.
			decl.Ix("run_id", "id").Formerly("run"),
			// The retention sweep of old outputs.
			decl.Ix("finished_at").Formerly("finished"),
		},
	}
}
