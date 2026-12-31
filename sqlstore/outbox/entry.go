package outbox

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

// entryCols is the column list entry.targets scans, in order.
const entryCols = "id, flow, version, input, run_key, keep_key, run_at, queue, priority, labels, attempts, created_at"

// entry is one claimed or listed outbox row.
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
}

func (e *entry) targets() []any {
	return []any{&e.id, &e.flow, &e.version, &e.input, &e.key, &e.keepKey, &e.runAt, &e.queue, &e.priority, &e.labels, &e.attempts, &e.created}
}

// labelMap decodes the labels. This package writes them from a map, so an
// error means the row was edited by hand.
func (e *entry) labelMap() (map[string]string, error) {
	var m map[string]string
	if err := json.Unmarshal([]byte(e.labels), &m); err != nil {
		return nil, fmt.Errorf("outbox: entry %s labels: %w", e.id, err)
	}
	return m, nil
}

// dead is e as ListDead and a DeadFunc see it.
func (e *entry) dead(attempts int64, lastErr string) DeadEntry {
	labels, _ := e.labelMap() // a hand-edited row lists without labels
	d := DeadEntry{ID: e.id, Flow: e.flow, Version: int(e.version), Input: append([]byte(nil), e.input...), Key: e.key.String, KeepKey: e.keepKey == 1,
		Queue: e.queue, Priority: int(e.priority), Labels: labels, Attempts: int(attempts), LastErr: lastErr, CreatedAt: fromNanos(e.created)}
	if e.runAt != 0 {
		d.At = fromNanos(e.runAt)
	}
	return d
}

// fromNanos is Unix nanoseconds as a UTC time.
func fromNanos(n int64) time.Time { return time.Unix(0, n).UTC() }
