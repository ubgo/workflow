package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// attemptErrorsTable is wf_attempt_errors: one row is one failed attempt of a
// run, in the run's bounded error history (RL-19).
func attemptErrorsTable() table {
	return decl.Table{
		Stem: tblAttemptErr,
		Type: "AttemptError",
		Cols: []decl.Column{
			// id orders a run's history and is the key.
			decl.Serial("id"),
			decl.Col("run_id", decl.ID),
			decl.Col("step", decl.Name),
			decl.Col("attempt", decl.Int),
			decl.Col("err", decl.Text),
			decl.Col("stack", decl.Text),
			decl.Col("at", decl.Int),
		},
		Indexes: []decl.Index{
			// A run's history, newest first, and its trim to the bound.
			decl.Ix("run_id", "id").Formerly("run"),
		},
	}
}
