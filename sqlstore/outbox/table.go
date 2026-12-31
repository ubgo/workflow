package outbox

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// tableStem names the table, <prefix>outboxes.
const tableStem = "outboxes"

// table is <prefix>outboxes: one row is one start written in an app's
// transaction and waiting for a relay, or dead after its last failure.
func table() decl.Table {
	return decl.Table{
		Stem: tableStem,
		Type: "Outbox",
		Cols: []decl.Column{
			// seq is the relay order: first written, first relayed.
			decl.Serial("seq"),
			// id is the entry's ID and the run's key when it had none.
			decl.Col("id", decl.ID),
			decl.Col("flow", decl.Name),
			// version is the flow version Write was given (0 from a
			// trigger); the relay starts the version of its Route.
			decl.Col("version", decl.Int),
			// input is the plain JSON of the flow's input.
			decl.Col("input", decl.Blob),
			// run_key is the key Write was given; NULL: the entry's ID.
			decl.Null("run_key", decl.Name),
			// keep_key is 1 when the run keeps run_key after its end.
			decl.Col("keep_key", decl.Int),
			// run_at is the start's due time (0: now).
			decl.Col("run_at", decl.Int),
			decl.Col("queue", decl.Name),
			decl.Col("priority", decl.Int),
			// labels is a JSON object.
			decl.Col("labels", decl.Text),
			// status is pending or dead.
			decl.Col("status", decl.Short),
			// attempts counts failed starts.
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
			// An entry's ID names one entry: the relay's delete, ListDead
			// and Requeue find it by it, and it is a run's key.
			decl.Keys("id"),
		},
		Indexes: []decl.Index{
			// The relay's claim, one flow at a time: the due pending entries
			// of a flow in claim order, so a claim reads only the rows it
			// takes, never another flow's or the rest of the backlog.
			decl.Ix("status", "flow", "due", "seq"),
			// The read of a claimed batch by its lease token.
			decl.Ix("lease_token"),
		},
	}
}
