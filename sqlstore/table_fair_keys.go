package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// fairKeysTable is wf_fair_keys: one row is one round-robin key of a workflow
// and its pass: where its last admitted run ends in virtual time.
func fairKeysTable() table {
	return decl.Table{
		Stem: tblFairKeys,
		Type: "FairKey",
		Cols: []decl.Column{
			decl.Col("workflow", decl.Name),
			decl.Col("fkey", decl.Name),
			decl.Col("pass", decl.Int),
		},
		Key: decl.Keys("workflow", "fkey"),
	}
}
