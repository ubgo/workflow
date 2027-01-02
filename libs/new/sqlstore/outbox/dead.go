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
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// DeadEntry is an entry as ListDead, a DeadFunc and a DropFunc see it. A dead one
// failed WithMaxAttempts times and is not relayed any more, until Requeue.
type DeadEntry struct {
	ID        string            // what Requeue takes
	Flow      string            // the name of the flow to start
	Version   int               // the flow's version when Write was called; 0 from a trigger
	Input     []byte            // the plain JSON of the input
	Key       string            // the key Write was given; empty: the entry's ID is the key
	KeepKey   bool              // whether KeepKey was given
	At        time.Time         // when the run is due; zero: when it is relayed
	Queue     string            // empty: the flow's own
	Priority  int               // higher goes first
	Labels    map[string]string // the labels of the run
	Attempts  int               // how many starts failed
	LastErr   string            // why the last one failed; bytes no database keeps are U+FFFD
	CreatedAt time.Time         // when Write was called
}

// Limits of one ListDead page.
const (
	defaultDeadPage = 100
	maxDeadPage     = 1000
)

// DeadQuery selects a page of dead entries, oldest first.
type DeadQuery struct {
	// Flow is the flow whose entries to list; empty: every flow's.
	Flow string
	// After is the ID of the last entry of the page before; empty: begin at
	// the oldest.
	After string
	// Limit is how many entries to return: 100 when it is not above 0, and
	// never more than 1000.
	Limit int
}

// ListDead returns a page of dead entries, oldest first. When DeadQuery.After names
// no dead entry (it was requeued meanwhile), the error is workflow.ErrNotFound: begin
// again without it. Entries it cannot read, such as one edited by hand, are left out of
// the page, and the error is then a *backend.DamagedError with their IDs beside it. Each
// of them takes a place of the page, and may be the After of the next one.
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
		err := o.read(ctx, func(ctx context.Context, db dbx.Conn) error {
			return sqlb.One(ctx, db, sqlb.NewQuery(find, []any{q.After, statusDead}, []any{&seq}))
		})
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
	var damaged backend.DamagedError
	read := func() error {
		row := e.row()
		if row.bad != nil {
			damaged.Names = append(damaged.Names, row.id)
			damaged.Err = errors.Join(damaged.Err, fmt.Errorf("outbox: entry %s: %w", row.id, row.bad))
			return nil
		}
		out = append(out, row.dead(row.attempts, lastErr.String))
		return nil
	}
	err := o.read(ctx, func(ctx context.Context, db dbx.Conn) error {
		out, damaged = nil, backend.DamagedError{}
		return sqlb.Each(ctx, db, sqlb.NewQuery(page, args, append(e.targets(), &lastErr)), read)
	})
	if err != nil {
		return nil, fmt.Errorf("outbox: list dead entries: %w", err)
	}
	if len(damaged.Names) > 0 {
		return out, &damaged
	}
	return out, nil
}

// Requeue makes a dead entry due at once, with its failures forgotten. Call
// Relay.Notify to have it relayed now. The run's key and id stay what they were, so
// an entry whose run exists after all starts no second one. When id names no dead
// entry the error is workflow.ErrNotFound.
func (o *Outbox) Requeue(ctx context.Context, id string) error {
	if err := hostkit.HostCall(ctx, "outbox.Requeue"); err != nil {
		return err
	}
	now, nowArgs := o.nowSQL() // due at once by the database's clock (or WithClock's)
	args := slices.Concat([]any{statusPending}, nowArgs, []any{id, statusDead})
	n, err := o.exec(ctx, o.base.SQL(`
		UPDATE {outboxes}
		SET status = ?, attempts = 0, due = `+now+`, lease_token = NULL, lease_until = 0
		WHERE id = ? AND status = ?`), args...)
	if err != nil {
		return fmt.Errorf("outbox: requeue %q: %w", id, err)
	}
	if n == 0 {
		return fmt.Errorf("%w: dead entry %q", workflow.ErrNotFound, id)
	}
	return nil
}
