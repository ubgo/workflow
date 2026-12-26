package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// aggregateItemsTable is wf_aggregate_items: one row is one item added to an
// AggregateStore group.
func aggregateItemsTable() table {
	return decl.Table{
		Stem: tblAggItems,
		Type: "AggregateItem",
		Cols: []decl.Column{
			// id orders a group's items and is the key.
			decl.Serial("id"),
			decl.Col("group_hash", decl.ID),
			decl.Col("item", decl.Blob),
			decl.Col("at_ns", decl.Int),
		},
		Indexes: []decl.Index{
			// A group's items in order, their count and their trim.
			decl.Ix("group_hash", "id").Formerly("group_id"),
		},
	}
}
