package outbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow"
)

// DeadEntry is an entry that failed WithMaxAttempts starts and is no
// longer relayed, as ListDead and a DeadFunc see it.
type DeadEntry struct {
	ID       string // what Requeue takes
	Flow     string
	Version  int    // the version Write was given; 0 from a trigger
	Input    []byte // the plain JSON of the input
	Key      string // the key Write was given; empty: the entry's ID
	KeepKey  bool   // the run keeps Key after its end
	At       time.Time
	Queue    string
	Priority int
	Labels   map[string]string
	Attempts int    // how many starts failed
	LastErr  string // the last start's error
	// CreatedAt is when the entry was written.
	CreatedAt time.Time
}

// Limits of one ListDead page.
const (
	defaultDeadPage = 100
	maxDeadPage     = 1000
)

// DeadQuery selects a page of dead entries, oldest first.
type DeadQuery struct {
	// Flow keeps only entries of this flow; empty keeps all.
	Flow string
	// After continues after the entry with this ID (the last of the
	// previous page); empty starts at the oldest.
	After string
	// Limit is the page size: zero means 100; it is capped at 1000.
	Limit int
}

// ListDead returns a page of dead entries, oldest first. An After that
// names no dead entry returns workflow.ErrNotFound rather than restarting.
func (o *Outbox) ListDead(ctx context.Context, q DeadQuery) ([]DeadEntry, error) {
	limit := q.Limit
	switch {
	case limit <= 0:
		limit = defaultDeadPage
	case limit > maxDeadPage:
		limit = maxDeadPage
	}
	where := "status = ?"
	args := []any{statusDead}
	if q.Flow != "" {
		where += " AND flow = ?"
		args = append(args, q.Flow)
	}
	if q.After != "" {
		var seq int64
		find := o.base.SQL("SELECT seq FROM {outboxes} WHERE id = ? AND status = ?")
		err := sqlb.One(o.base.Whole(ctx), o.db, sqlb.NewQuery(find, []any{q.After, statusDead}, []any{&seq}))
		if errors.Is(err, sqlb.ErrNoRows) {
			return nil, fmt.Errorf("%w: dead entry %q", workflow.ErrNotFound, q.After)
		}
		if err != nil {
			return nil, fmt.Errorf("outbox: read dead entry %q: %w", q.After, err)
		}
		where += " AND seq > ?"
		args = append(args, seq)
	}
	args = append(args, limit)
	page := o.base.SQL("SELECT " + entryCols + ", last_err FROM {outboxes} WHERE " + where + " ORDER BY seq LIMIT ?")
	var out []DeadEntry
	var e entry
	var lastErr sql.NullString
	err := sqlb.Each(o.base.Whole(ctx), o.db, sqlb.NewQuery(page, args, append(e.targets(), &lastErr)), func() error {
		out = append(out, e.dead(e.attempts, lastErr.String))
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("outbox: list dead entries: %w", err)
	}
	return out, nil
}

// Requeue makes a dead entry pending again with a fresh attempt count, due
// at once (Relay.Notify sends it now). It keeps the entry's ID, so the
// run's key is the same as before. An id that names no dead entry returns
// workflow.ErrNotFound.
func (o *Outbox) Requeue(ctx context.Context, id string) error {
	now, nowArgs := o.nowSQL() // due at once by the database's clock (or WithClock's)
	args := slices.Concat([]any{statusPending}, nowArgs, []any{id, statusDead})
	res, err := o.db.ExecContext(o.base.Whole(ctx), o.base.SQL(`
		UPDATE {outboxes}
		SET status = ?, attempts = 0, due = `+now+`, lease_token = NULL, lease_until = 0
		WHERE id = ? AND status = ?`), args...)
	if err != nil {
		return fmt.Errorf("outbox: requeue %q: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("outbox: requeue %q: rows affected: %w", id, err)
	}
	if n == 0 {
		return fmt.Errorf("%w: dead entry %q", workflow.ErrNotFound, id)
	}
	return nil
}
