package outbox

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// table is wf_outboxes: one row is one job written in an application's
// transaction and waiting for the relay to enqueue it on the target queue,
// or dead after its last failed attempt.
func table() decl.Table {
	return decl.Table{
		Stem: tableStem,
		Type: "Outbox",
		Was:  formerStem,
		Cols: []decl.Column{
			// seq is the relay order: first written, first relayed; it is
			// the key.
			decl.Serial("seq"),
			// id is the entry's ID and the default idempotency key.
			decl.Col("id", decl.ID),
			decl.Col("workflow", decl.Name),
			decl.Null("payload", decl.Blob),
			decl.Col("labels", decl.Text),
			// idem is the job's own idempotency key; NULL when it had none.
			decl.Null("idem", decl.Name),
			decl.Col("priority", decl.Int),
			// run_at is Job.RunAt (0: now), passed on to the target.
			decl.Col("run_at", decl.Int),
			// status is statusPending or statusDead.
			decl.Col("status", decl.Short),
			// attempts counts failed enqueues.
			decl.Col("attempts", decl.Int),
			// due is when the entry may be claimed (after a failure: its
			// backoff).
			decl.Col("due", decl.Int),
			decl.Null("lease_token", decl.ID),
			decl.Col("lease_until", decl.Int),
			decl.Col("created_at", decl.Int),
			decl.Null("last_err", decl.Text),
		},
		Uniques: [][]string{
			// An entry's ID names one entry: the relay, ListDead and Requeue
			// find it by it.
			decl.Keys("id"),
		},
		Indexes: []decl.Index{
			// The relay's claim: pending entries that are due.
			decl.Ix("status", "due").Formerly("claim"),
			// The relay's lease checks of a claimed entry by its lease token.
			decl.Ix("lease_token").Formerly("lease"),
		},
	}
}
