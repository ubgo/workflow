package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// startsTable is wf_starts: one row is one run start counted against a
// workflow's start-rate limit.
func startsTable() table {
	return decl.Table{
		Stem: tblStarts,
		Type: "Start",
		Cols: []decl.Column{
			// id is the key.
			decl.Serial("id"),
			decl.Col("workflow", decl.Name),
			decl.Col("lim", decl.Int),
			decl.Col("rkey", decl.Name),
			decl.Col("started_at", decl.Int),
		},
		Indexes: []decl.Index{
			// The starts of one limit of a workflow inside its window.
			decl.Ix("workflow", "lim", "rkey", "started_at").Formerly("window"),
		},
	}
}
