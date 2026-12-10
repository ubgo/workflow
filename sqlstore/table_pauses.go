package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// pausesTable is wf_pauses: one row per paused target (a pause* kind,
// pause.go, and the workflow or queue name), so Pause is idempotent.
func pausesTable() table {
	return decl.Table{
		Stem: tblPauses,
		Type: "Pause",
		Cols: []decl.Column{
			decl.Col("kind", decl.Short),
			decl.Col("name", decl.Name),
		},
		Key: decl.Keys("kind", "name"),
	}
}
