package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runLabelsTable is wf_run_labels: one row is one (key, value) of a run's
// Job.Labels, each cut to labelIndexWidth characters (labels.go); runs.labels
// is the exact copy.
func runLabelsTable() table {
	return decl.Table{
		Stem: tblRunLabels,
		Type: "RunLabel",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("lkey", decl.Name),
			decl.Col("lval", decl.Name),
		},
		// Not keyed (run_id, lkey): two long keys may share their indexed
		// prefix.
		Key: decl.Keys("run_id", "lkey", "lval"),
		Indexes: []decl.Index{
			// A label filter: the runs with a key, or a key and value.
			decl.Ix("lkey", "lval", "run_id").Formerly("kv"),
		},
	}
}
