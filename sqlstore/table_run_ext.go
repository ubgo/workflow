package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runExtTable is wf_run_exts: one row per run, written with it: its queue
// (fixed at enqueue), its idempotency key as given (RunRetrier takes it again
// from here), Job.Retry as JSON (NULL: no override), when its first attempt
// was claimed (0: none yet), and 1 when a step ended it with workflow.Discard.
func runExtTable() table {
	return decl.Table{
		Stem: tblRunExt,
		Type: "RunExt",
		Was:  "run_ext",
		Cols: []decl.Column{
			decl.Col("run_id", decl.ID),
			decl.Col("queue", decl.Name),
			decl.Null("idem_key", decl.Name),
			decl.Null("retry", decl.Text),
			decl.Col("started_at", decl.Int),
			decl.Col("discarded", decl.Int),
		},
		Key: decl.Keys("run_id"),
		Indexes: []decl.Index{
			// The runs of one queue.
			decl.Ix("queue").Formerly("queue"),
		},
	}
}
