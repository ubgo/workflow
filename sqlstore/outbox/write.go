package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// WriteOption sets a field of the start Write keeps.
type WriteOption func(*start)

// start is what one entry starts.
type start struct {
	key      string
	keepKey  bool
	at       time.Time
	queue    string
	priority int
	labels   map[string]string
}

// Key is the run's key (workflow.Key), free again when the run has ended. An
// entry whose key another run holds when it is relayed starts nothing, as
// Start would: the relay logs it and tells WithOnDropped. Without Key the
// entry's ID is the key.
func Key(k string) WriteOption { return func(s *start) { s.key = k } }

// KeepKey keeps the run's key taken after the run has ended (workflow.KeepKey):
// a later entry with the same key and input starts nothing. Each one is a
// warning in the log; WithOnDropped takes its place.
func KeepKey() WriteOption { return func(s *start) { s.keepKey = true } }

// At is when the run is due (workflow.At). Zero: when relayed.
func At(t time.Time) WriteOption { return func(s *start) { s.at = t } }

// Queue is the run's queue (workflow.Queue). Empty: the flow's own.
func Queue(name string) WriteOption { return func(s *start) { s.queue = name } }

// Priority is the run's priority (workflow.Priority).
func Priority(p int) WriteOption { return func(s *start) { s.priority = p } }

// Labels are the run's labels (workflow.Labels).
func Labels(m map[string]string) WriteOption { return func(s *start) { s.labels = m } }

// insertSQL writes one entry; now is the SQL of the time it is due and written.
func insertSQL(now string) string {
	return `INSERT INTO {outboxes} (
			id, flow, version, input,
			run_key, keep_key, run_at, queue, priority, labels,
			status, attempts, due, lease_until, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ` + now + `, 0, ` + now + `)`
}

// Write keeps a start of fl with input in inside the app's transaction tx
// and returns the entry's ID. The entry exists only if tx commits; tx must
// be open on the database the outbox lives in. The input is checked here
// the way the flow decodes it, so a start the flow can never read is
// refused before it is kept.
func Write[In, Out any](ctx context.Context, o *Outbox, tx *sql.Tx, fl workflow.Flow[In, Out], in In, opts ...WriteOption) (string, error) {
	if o == nil || tx == nil {
		return "", fmt.Errorf("%w: outbox.Write needs an outbox and a transaction", ErrInvalid)
	}
	if err := fl.Err(); err != nil {
		return "", err
	}
	var s start
	for _, opt := range opts {
		opt(&s)
	}
	input, err := json.Marshal(in)
	if err != nil {
		return "", fmt.Errorf("outbox: encode the input of %s: %w", fl.Name(), err)
	}
	if err := fl.CheckInput(input); err != nil {
		return "", err
	}
	if s.labels == nil {
		s.labels = map[string]string{}
	}
	labels, err := json.Marshal(s.labels)
	if err != nil {
		return "", fmt.Errorf("outbox: encode labels: %w", err)
	}
	var key any // NULL: the entry's ID is the key
	if s.key != "" {
		key = s.key
	}
	id, err := o.newID()
	if err != nil {
		return "", err
	}
	now, nowArgs := o.nowSQL() // due now and written now, by the database's clock (or WithClock's)
	args := slices.Concat([]any{
		id, fl.Name(), fl.Version(), input,
		key, dbx.BoolInt(s.keepKey), dbx.Nanos(s.at), s.queue, s.priority, string(labels),
		statusPending,
	}, nowArgs, nowArgs)
	_, err = tx.ExecContext(ctx, o.base.SQL(insertSQL(now)), args...)
	if err != nil {
		return "", fmt.Errorf("outbox: write: %w", err)
	}
	return id, nil
}
