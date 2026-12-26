package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// aggregateGroupsTable is wf_aggregate_groups: one row is one AggregateStore
// group and its version.
func aggregateGroupsTable() table {
	return decl.Table{
		Stem: tblAggGroups,
		Type: "AggregateGroup",
		Cols: []decl.Column{
			decl.Col("group_hash", decl.ID),
			decl.Col("gkey", decl.Text),
			decl.Col("ver", decl.Int),
		},
		Key: decl.Keys("group_hash"),
	}
}
