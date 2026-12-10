package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// runsTable is wf_runs: one row is one run of a workflow, from its enqueue to
// its end: what it runs, when, its status and why it failed.
func runsTable() table {
	return decl.Table{
		Stem: tblRuns,
		Type: "Run",
		Cols: []decl.Column{
			// seq orders runs first come, first served across nodes; it is the
			// key.
			decl.Serial("seq"),
			decl.Col("id", decl.ID),
			decl.Null("scheduled_id", decl.ID),
			decl.Col("workflow", decl.Name),
			decl.Null("payload", decl.Blob),
			decl.Col("labels", decl.Text),
			// idem_active holds the idempotency key while the run is not
			// terminal and NULL after, so the unique key on (workflow,
			// idem_active) holds a key exactly as long as Client.Enqueue
			// documents.
			decl.Null("idem_active", decl.Name),
			decl.Col("priority", decl.Int),
			decl.Col("bucket", decl.Name),
			decl.Col("rate_keys", decl.Text),
			// status is one of the run* constants (sqlstore.go).
			decl.Col("status", decl.Short),
			decl.Col("run_at", decl.Int),
			// sig_floor is the highest signal id when the run was enqueued:
			// the run takes only signals above it (the Signal look-back).
			decl.Col("sig_floor", decl.Int),
			decl.Col("created_at", decl.Int),
			decl.Col("finished_at", decl.Int),
			decl.Null("err", decl.Text),
			decl.Null("fail_step", decl.Name),
			decl.Null("fail_input", decl.Blob),
			decl.Null("fail_token", decl.ID),
			decl.Col("fail_until", decl.Int),
			decl.Col("notified", decl.Int),
			decl.Col("notify_until", decl.Int),
			decl.Col("ver", decl.Int),
		},
		Uniques: [][]string{
			// Every statement finds a run by its id.
			decl.Keys("id"),
			// A schedule's fire enqueues at most one run (NULL for every other
			// run).
			decl.Keys("scheduled_id"),
			// One live run per idempotency key of a workflow (idem_active is
			// NULL once the run ends).
			decl.Keys("workflow", "idem_active"),
		},
		Indexes: []decl.Index{
			// A workflow's runs in one status: admission and the dispatcher's
			// due and failure scans.
			decl.Ix("status", "workflow").Formerly("status"),
		},
	}
}
