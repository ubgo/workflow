package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// journalTable is wf_journals: one row is one journaled value of a run under
// one key (JournalStore, PromiseStore).
func journalTable() table {
	return decl.Table{
		Stem: tblJournal,
		Type: "Journal",
		Was:  "journal",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("key_hash", decl.ID),
			decl.Col("jkey", decl.Text),
			decl.Col("val", decl.Blob),
		},
		Key: decl.Keys("run_id", "key_hash"),
	}
}
