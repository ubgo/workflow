package outbox

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// tableStem is the table's name without the prefix.
const tableStem = "outboxes"

// table is one row for each start that Write or a trigger kept and no relay is done
// with yet.
func table() decl.Table {
	return decl.Table{
		Stem: tableStem,
		Type: "Outbox",
		Cols: []decl.Column{
			// seq counts the entries: first written, first relayed.
			decl.Serial("seq"),
			// id is the entry's ID and the run's key when it had none.
			decl.Col("id", decl.ID),
			decl.Col("flow", decl.Name),
			// version is the flow's when Write was called, 0 from a
			// trigger. It is for people: a relay starts its Route's.
			decl.Col("version", decl.Int),
			// input is the plain JSON of the flow's input.
			decl.Col("input", decl.Blob),
			// run_key is the key Write was given; NULL: id is the key.
			decl.Null("run_key", decl.Key),
			// keep_key is 1 when the run keeps run_key after its end.
			decl.Col("keep_key", decl.Int),
			// run_at is the start's due time (0: now).
			decl.Col("run_at", decl.Int),
			decl.Col("queue", decl.Name),
			decl.Col("priority", decl.Int),
			// labels is a JSON object.
			decl.Col("labels", decl.Text),
			// status is statusPending or statusDead.
			decl.Col("status", decl.Short),
			// attempts counts the starts that failed.
			decl.Col("attempts", decl.Int),
			// due is when a relay may claim the entry: when it was
			// written, and after a failure when its backoff ends.
			decl.Col("due", decl.Int),
			// lease_token names the claim that has the entry, until
			// lease_until, which is 0 when none has it. A failed entry
			// keeps the token of its last claim.
			decl.Null("lease_token", decl.ID),
			decl.Col("lease_until", decl.Int),
			decl.Col("created_at", decl.Int),
			decl.Null("last_err", decl.Text),
		},
		Uniques: [][]string{
			// An ID names one entry: a relay deletes by it, ListDead and
			// Requeue find by it, and a run's id is made from it.
			decl.Keys("id"),
		},
		Indexes: []decl.Index{
			// A claim: the due entries of one flow in the order they are
			// taken, so it reads no row but the ones it takes.
			decl.Ix("status", "flow", "due", "seq"),
			// The entries a claim has taken.
			decl.Ix("lease_token"),
		},
	}
}
