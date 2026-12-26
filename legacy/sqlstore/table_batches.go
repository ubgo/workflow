package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// batchesTable is wf_batches: one row is one batch of BatchStore, its
// batch.State as a JSON document.
func batchesTable() table {
	return decl.Table{
		Stem: tblBatches,
		Type: "Batch",
		Cols: []decl.Column{
			decl.Col("id", decl.Name),
			// doc is the batch.State as JSON; ver is bumped first by every
			// Update, which is how Update locks the row (BatchStore).
			decl.Col("doc", decl.Text),
			decl.Col("ver", decl.Int),
			// finished is 1 once the batch is closed, so Unfinished and the
			// retention guard read an index, not every document.
			decl.Col("finished", decl.Int),
		},
		Key: decl.Keys("id"),
		Indexes: []decl.Index{
			// The open batches (Unfinished, the retention guard).
			decl.Ix("finished").Formerly("open"),
		},
	}
}
