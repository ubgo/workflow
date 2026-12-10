package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// nodesTable is wf_nodes: one row is one node (client) of the cluster: its
// mode, queues and workers, and when it was last seen.
func nodesTable() table {
	return decl.Table{
		Stem: tblNodes,
		Type: "Node",
		Cols: []decl.Column{
			decl.Col("id", decl.Name),
			decl.Col("mode", decl.Short),
			decl.Col("queues", decl.Text),
			decl.Col("workers", decl.Int),
			decl.Col("running", decl.Int),
			decl.Col("started_at", decl.Int),
			decl.Col("last_seen", decl.Int),
		},
		Key: decl.Keys("id"),
	}
}
