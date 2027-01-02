package outbox

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// entryCols are the columns entry.targets reads, in its order.
const entryCols = "id, flow, version, input, run_key, keep_key, run_at, queue, priority, labels, attempts, created_at"

// entry is one row of the table, as claimed or listed.
type entry struct {
	id       string
	flow     string
	version  int64
	input    []byte
	key      sql.NullString
	keepKey  int64
	runAt    int64
	queue    string
	priority int64
	labels   string
	attempts int64
	created  int64

	nums dbx.Numbers
	bad  error // a number column holds none, which SQLite allows: the entry cannot be read
	slow bool  // its start, or the question for its run, used up the start timeout
}

func (e *entry) targets() []any {
	n := &e.nums
	return []any{
		&e.id, &e.flow, n.Into("version", &e.version), &e.input,
		&e.key, n.Into("keep_key", &e.keepKey), n.Into("run_at", &e.runAt), &e.queue, n.Into("priority", &e.priority), &e.labels,
		n.Into("attempts", &e.attempts), n.Into("created_at", &e.created),
	}
}

// row is a copy of the row that was scanned last into the targets.
func (e *entry) row() *entry {
	out := *e
	out.bad, out.nums = e.nums.Take(), dbx.Numbers{}
	return &out
}

// labelMap decodes the labels. Write and the triggers always write a JSON object, so
// an error means that somebody edited the row by hand.
func (e *entry) labelMap() (map[string]string, error) {
	var m map[string]string
	if err := json.Unmarshal([]byte(e.labels), &m); err != nil {
		return nil, fmt.Errorf("outbox: entry %s labels: %w", e.id, err)
	}
	return m, nil
}

// dead is e as the app sees it, with a count of failures and the last error.
func (e *entry) dead(attempts int64, lastErr string) DeadEntry {
	labels, _ := e.labelMap() // a hand-edited row lists without labels
	return DeadEntry{
		ID:        e.id,
		Flow:      e.flow,
		Version:   int(e.version),
		Input:     append([]byte(nil), e.input...),
		Key:       e.key.String,
		KeepKey:   e.keepKey == 1,
		At:        dbx.FromNanos(e.runAt),
		Queue:     e.queue,
		Priority:  int(e.priority),
		Labels:    labels,
		Attempts:  int(attempts),
		LastErr:   lastErr,
		CreatedAt: time.Unix(0, e.created).UTC(), // never "none", as a zero run_at is
	}
}

// run is the id of the run e starts. It is made from the entry's ID, so an entry that
// is relayed again finds its run by it, also when that run has ended and its key is
// free, or held by another run.
func (e *entry) run() workflow.RunID {
	sum := sha256.Sum256([]byte("outbox\x00" + e.flow + "\x00" + e.id))
	return workflow.RunID("r_" + hex.EncodeToString(sum[:16]))
}

// checkKey refuses a key that Start refuses each time: Write takes none, and the
// KeyColumn of a trigger takes any text. It is the one thing of an entry that no deploy
// can mend, and that nobody checked when the entry was written. The text of the key is not
// in the error, which goes to the log.
func (e *entry) checkKey() error {
	if e.key.Valid && hostkit.CheckRunKey(e.key.String) != nil {
		return fmt.Errorf("%w: the key of outbox entry %s is none that a run may have (see workflow.Key)", workflow.ErrMisuse, e.id)
	}
	return nil
}

// startOptions are the options e's run starts with. Without a key of the app's, the
// key is the entry's ID and is kept. An error says that the labels could not be read;
// the options are good without them.
func (e *entry) startOptions() ([]workflow.StartOption, error) {
	opts := []workflow.StartOption{workflow.Key(e.id), workflow.Priority(int(e.priority))}
	if e.key.Valid {
		opts[0] = workflow.Key(e.key.String)
	}
	if !e.key.Valid || e.keepKey == 1 {
		opts = append(opts, workflow.KeepKey())
	}
	if e.runAt != 0 {
		opts = append(opts, workflow.At(dbx.FromNanos(e.runAt)))
	}
	if e.queue != "" {
		opts = append(opts, workflow.Queue(e.queue))
	}
	labels, err := e.labelMap()
	if len(labels) > 0 {
		opts = append(opts, workflow.Labels(labels))
	}
	return opts, err
}
