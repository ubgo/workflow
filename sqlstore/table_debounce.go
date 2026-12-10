package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// debounceTable is wf_debounces: one row is one DebounceStore burst: its key,
// when it started, when its run is due and the run it enqueued.
func debounceTable() table {
	return decl.Table{
		Stem: tblDebounce,
		Type: "Debounce",
		Was:  "debounce",
		Cols: []decl.Column{
			decl.Col("key_hash", decl.ID),
			decl.Col("dkey", decl.Text),
			decl.Col("first_at", decl.Int),
			decl.Col("run_at", decl.Int),
			decl.Col("run_id", decl.Name),
			decl.Col("scheduled_id", decl.Name),
			decl.Col("ver", decl.Int),
		},
		Key: decl.Keys("key_hash"),
		Indexes: []decl.Index{
			// The sweep of bursts whose run is due.
			decl.Ix("run_at").Formerly("run_at"),
		},
	}
}
