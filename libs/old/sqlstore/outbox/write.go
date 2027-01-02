package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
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
// refuses, an empty one too.
func Key(k string) WriteOption {
	return func(s *start) { s.key = sql.NullString{String: k, Valid: true} }
}

// KeepKey keeps the key taken after the run has ended, as workflow.KeepKey: a later
// entry with the same key and input starts nothing.
func KeepKey() WriteOption { return func(s *start) { s.keepKey = true } }

// At is when the run is due, as workflow.At. The zero time: when it is relayed. Write
// refuses the times that workflow.At refuses.
func At(t time.Time) WriteOption { return func(s *start) { s.at = t } }

// Queue is the run's queue, as workflow.Queue. Empty: the flow's own. Write refuses the
// names that workflow.Queue refuses.
func Queue(name string) WriteOption { return func(s *start) { s.queue = name } }

// Priority is the run's priority, as workflow.Priority: higher first. Write refuses
// math.MinInt, as Start does.
func Priority(p int) WriteOption { return func(s *start) { s.priority = p } }

// Labels are the run's labels, as workflow.Labels. Write refuses those that
// workflow.Labels refuses.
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
// commit, there is no entry and no run. What could never start is refused here, with the
// error of Start: an input that holds a marked secret (workflow.ErrSecret), one with text
// that is not UTF-8, a key, a time, a queue or a label no start may have (workflow.ErrMisuse), and
// an input the flow could not read. What only the host knows, such as whether it has
// queues, shows when the entry is relayed.
//
// As Start, it refuses a flow's own Ctx (workflow.ErrMisuse): every pass would write the
// entry again. Write it inside an action, and give it [Key] and [KeepKey] there. Unlike
// Start, Write makes no key from the call, so an action that is tried again after a crash
// writes a second entry. With both it starts nothing; with Key alone it starts a second run
// when the first has ended by then. Take the key from the work, such as the order's id. In a
// Do a hash of workflow.CallKey in hex does too, with a suffix for each entry when the action
// writes several. The CallKey itself is refused, and in a workflow.Run it is new after a
// reset. A key of the work with another input is workflow.ErrKeyConflict when it is relayed, and is tried again
// until [WithMaxAttempts]. After any error of the database, roll tx back.
func Write[In, Out any](ctx context.Context, o *Outbox, tx *sql.Tx, fl workflow.Flow[In, Out], in In, opts ...WriteOption) (string, error) {
	if o == nil || tx == nil {
		return "", fmt.Errorf("%w: outbox.Write needs an outbox and a transaction", ErrInvalid)
	}
	if err := hostkit.HostCall(ctx, "outbox.Write"); err != nil {
		return "", err
	}
	if err := fl.Err(); err != nil {
		return "", err
	}
	var s start
	for _, opt := range opts {
		if opt != nil {
			opt(&s)
		}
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
	e := entry{id: id, flow: fl.Name(), key: s.key, priority: int64(s.priority), queue: s.queue, labels: string(labels)}
	if e.input, err = startInput(fl, in, &e, s.at); err != nil {
		return "", fmt.Errorf("outbox: write a start of %s: %w", fl.Name(), err)
	}
	now, nowArgs := o.nowSQL() // due now and written now, by the database's clock (or WithClock's)
	args := slices.Concat([]any{
		id, fl.Name(), fl.Version(), e.input,
		s.key, dbx.BoolInt(s.keepKey), dbx.Nanos(s.at), s.queue, s.priority, string(labels),
		statusPending,
	}, nowArgs, nowArgs)
	if err := context.Cause(ctx); err != nil {
		return "", fmt.Errorf("outbox: write: %w", err)
	}
	_, err = tx.ExecContext(o.base.Whole(ctx), o.base.SQL(insertSQL(now)), args...) // SQLite may roll back all of tx when it is cut off
	if err != nil {
		return "", fmt.Errorf("outbox: write: %w", err)
	}
	return id, nil
}

// startInput is the input as Start gives it to a host, with e's options and at: the value
// itself goes through every check of Start. Its JSON would not do, since a secret in an
// interface and a bad byte of text no longer show in it. It starts nothing.
func startInput[In, Out any](fl workflow.Flow[In, Out], in In, e *entry, at time.Time) ([]byte, error) {
	opts, err := e.startOptions()
	if err != nil {
		return nil, err
	}
	opts = append(opts, workflow.At(at))
	var h keepHost
	if _, err := fl.Start(context.Background(), &h, in, opts...); err != nil {
		return nil, err
	}
	return h.input, fl.CheckInput(h.input)
}

// keepHost takes a start, keeps its input and does nothing else. Start asks its host
// for nothing but Start.
type keepHost struct {
	workflow.Host
	input []byte
}

func (h *keepHost) Start(_ context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	h.input = req.Input
	return workflow.RunRef{}, nil
}
