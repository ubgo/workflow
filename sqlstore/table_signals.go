package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// signalsTable is wf_signals: one row is one signal sent to the runs waiting
// on its name and key.
func signalsTable() table {
	return decl.Table{
		Stem: tblSignals,
		Type: "Signal",
		Cols: []decl.Column{
			// id orders the signals and is the key: a run takes only those
			// above its sig_floor.
			decl.Serial("id"),
			decl.Col("name", decl.Name),
			decl.Col("ev_key", decl.Name),
			decl.Null("payload", decl.Blob),
			decl.Col("created_at", decl.Int),
		},
		Indexes: []decl.Index{
			// A waiting run's next signal of its name and key.
			decl.Ix("name", "ev_key").Formerly("match"),
		},
	}
}
