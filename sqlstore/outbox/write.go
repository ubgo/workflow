package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// WriteOption sets a field of the start that Write keeps.
type WriteOption func(*start)

// start is what Write was asked to start, but for the flow and its input.
type start struct {
	key      sql.NullString // not valid: Key was not given
	keepKey  bool
	at       time.Time
	queue    string
	priority int
	labels   map[string]string
}

// Key is the run's key, as workflow.Key: the run has it until it ends. An entry whose
// key another run holds when it is relayed starts nothing (WithOnDropped). Without Key
// the entry's ID is the key, and is kept. Write refuses the keys that workflow.Key
// refuses, an empty one too, and on Postgres one of more than 191 characters.
func Key(k string) WriteOption {
	return func(s *start) { s.key = sql.NullString{String: k, Valid: true} }
}

// KeepKey keeps the key taken after the run has ended, as workflow.KeepKey: a later
// entry with the same key and input starts nothing.
func KeepKey() WriteOption { return func(s *start) { s.keepKey = true } }

// At is when the run is due, as workflow.At. The zero time: when it is relayed.
func At(t time.Time) WriteOption { return func(s *start) { s.at = t } }

// Queue is the run's queue, as workflow.Queue. Empty: the flow's own. On Postgres Write
// refuses one of more than 191 characters.
func Queue(name string) WriteOption { return func(s *start) { s.queue = name } }

// Priority is the run's priority, as workflow.Priority: higher first.
func Priority(p int) WriteOption { return func(s *start) { s.priority = p } }

// Labels are the run's labels, as workflow.Labels.
func Labels(m map[string]string) WriteOption { return func(s *start) { s.labels = m } }

// insertSQL writes one entry; now is the SQL of the time it is due and written.
func insertSQL(now string) string {
	return `INSERT INTO {outboxes} (
			id, flow, version, input,
			run_key, keep_key, run_at, queue, priority, labels,
			status, attempts, due, lease_until, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ` + now + `, 0, ` + now + `)`
}

// Write keeps a start of fl with input in, in the app's transaction tx, and returns
// the entry's ID. tx must be open on the database of the outbox; when it does not
// commit, there is no entry and no run. What could never start is refused here: an input
// the flow could not read, a key no start may have (workflow.ErrMisuse). What only the
// host knows, such as whether it has queues, shows when the entry is relayed. After any
// error of the database, roll tx back.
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
	if err := o.fits(s); err != nil {
		return "", err
	}
	if s.labels == nil {
		s.labels = map[string]string{}
	}
	labels, err := json.Marshal(s.labels)
	if err != nil {
		return "", fmt.Errorf("outbox: encode labels: %w", err)
	}
	id, err := o.newID()
	if err != nil {
		return "", err
	}
	e := entry{id: id, flow: fl.Name(), input: input, key: s.key, priority: int64(s.priority), queue: s.queue, labels: string(labels)}
	if err := e.startable(Target(fl)); err != nil {
		return "", fmt.Errorf("outbox: write a start of %s: %w", fl.Name(), err)
	}
	now, nowArgs := o.nowSQL() // due now and written now, by the database's clock (or WithClock's)
	args := slices.Concat([]any{
		id, fl.Name(), fl.Version(), input,
		s.key, dbx.BoolInt(s.keepKey), dbx.Nanos(s.at), s.queue, s.priority, string(labels),
		statusPending,
	}, nowArgs, nowArgs)
	_, err = tx.ExecContext(ctx, o.base.SQL(insertSQL(now)), args...)
	if err != nil {
		return "", fmt.Errorf("outbox: write: %w", err)
	}
	return id, nil
}

// maxName is how many characters Postgres takes of a key and of a queue's name.
const maxName = 191

// fits refuses what the table cannot hold. Postgres would refuse it too, and leave the
// app's transaction unusable.
func (o *Outbox) fits(s start) error {
	if !o.base.PG() {
		return nil
	}
	for what, v := range map[string]string{"key": s.key.String, "queue": s.queue} {
		if n := utf8.RuneCountInString(v); n > maxName {
			return fmt.Errorf("%w: a %s of %d characters; the outbox on Postgres takes %d", ErrInvalid, what, n, maxName)
		}
	}
	return nil
}
