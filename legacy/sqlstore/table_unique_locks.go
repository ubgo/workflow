package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// uniqueLocksTable is wf_unique_locks: one row is one UniqueStore lock, keyed
// by the SHA-256 of the key in hex so a key of any length fits every engine's
// index limit (the primary key is the lock itself, ADR-0003), and who holds it
// until when.
func uniqueLocksTable() table {
	return decl.Table{
		Stem: tblUnique,
		Type: "UniqueLock",
		Cols: []decl.Column{
			decl.Col("key_hash", decl.ID),
			decl.Col("ukey", decl.Text),
			decl.Col("owner", decl.Text),
			decl.Col("expires", decl.Int),
		},
		Key: decl.Keys("key_hash"),
		Indexes: []decl.Index{
			// The sweep of expired locks.
			decl.Ix("expires").Formerly("expires"),
		},
	}
}
