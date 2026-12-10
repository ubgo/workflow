package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// attemptErrNodeTable is wf_attempt_err_node: one row is the node that ran one
// recorded failed attempt.
func attemptErrNodeTable() table {
	return decl.Table{
		Stem: tblAttemptNode,
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("step", decl.Name),
			decl.Col("attempt", decl.Int),
			decl.Col("node", decl.Name),
		},
		Key: decl.Keys("run_id", "step", "attempt"),
	}
}
