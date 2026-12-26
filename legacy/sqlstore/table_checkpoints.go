package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// checkpointsTable is wf_checkpoints: one row is the checkpoint a step saved
// (SaveCheckpoint), until it expires.
func checkpointsTable() table {
	return decl.Table{
		Stem: tblCheckpoints,
		Type: "Checkpoint",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("step", decl.Name),
			decl.Null("data", decl.Blob),
			decl.Col("saved_at", decl.Int),
			decl.Col("expires_at", decl.Int),
		},
		Key: decl.Keys("run_id", "step"),
	}
}
