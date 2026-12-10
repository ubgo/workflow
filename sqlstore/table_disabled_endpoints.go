package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// disabledEndpointsTable is wf_disabled_endpoints: one row is one DisableStore
// key: its failure count, whether it is disabled and when it tripped.
func disabledEndpointsTable() table {
	return decl.Table{
		Stem: tblDisabled,
		Type: "DisabledEndpoint",
		Cols: []decl.Column{
			decl.Col("key_hash", decl.ID),
			decl.Col("dkey", decl.Text),
			decl.Col("fails", decl.Int),
			decl.Col("disabled", decl.Int),
			decl.Col("tripped", decl.Int),
			decl.Col("updated_at", decl.Int),
		},
		Key: decl.Keys("key_hash"),
	}
}
