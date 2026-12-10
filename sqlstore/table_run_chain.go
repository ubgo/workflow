package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runChainTable is wf_run_chains: one row is the rest of a run's job chain as
// JSON (chainDoc); next_wf names the next job's workflow once the run has
// succeeded and that workflow was not registered on the client that finished
// it.
func runChainTable() table {
	return decl.Table{
		Stem: tblRunChain,
		Type: "RunChain",
		Was:  "run_chain",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("chain", decl.Text),
			decl.Col("next_wf", decl.Name),
		},
		Key: decl.Keys("run_id"),
		Indexes: []decl.Index{
			// The handoffs waiting for a client that registers their workflow.
			decl.Ix("next_wf").Formerly("next"),
		},
	}
}
