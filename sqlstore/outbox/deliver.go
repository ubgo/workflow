package outbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow"
)

// claimWhere selects the due pending entries of the routed flows whose
// lease is free (never taken, released, or expired with a dead relay),
// first written first. in is the flow list's placeholders.
func claimWhere(in string) string {
	return "status = ? AND due <= ? AND lease_until < ? AND flow IN (" + in + ") ORDER BY seq LIMIT ?"
}

// claim leases up to a batch of due entries to this relay and reads them.
// Postgres locks the candidates with FOR UPDATE SKIP LOCKED, so concurrent
// relays pass over each other; SQLite, with one writer, claims with one
// conditional UPDATE.
func (r *Relay) claim(ctx context.Context) ([]*entry, string, error) {
	o := r.o
	now := o.clk.Now().UnixNano()
	token := randomID("obx")
	until := now + int64(r.lease)
	in := "?" + strings.Repeat(", ?", len(r.flows)-1)
	args := append(append([]any{statusPending, now, now}, r.flows...), r.batch)
	if o.pg() {
		if err := r.claimLocked(ctx, token, until, in, args); err != nil {
			return nil, "", err
		}
	} else if _, err := o.db.ExecContext(ctx, o.sql("UPDATE {t} SET lease_token = ?, lease_until = ? WHERE id IN (SELECT id FROM {t} WHERE "+claimWhere(in)+")"),
		append([]any{token, until}, args...)...); err != nil {
		return nil, "", fmt.Errorf("outbox: claim: %w", err)
	}
	var out []*entry
	var e entry
	err := sqlb.Each(ctx, o.db, sqlb.NewQuery(o.sql("SELECT "+entryCols+" FROM {t} WHERE lease_token = ? ORDER BY seq"), []any{token}, e.targets()),
		func() error { cp := e; out = append(out, &cp); return nil })
	if err != nil {
		return nil, "", fmt.Errorf("outbox: read claimed entries: %w", err)
	}
	return out, token, nil
}

// claimLocked is the Postgres claim: lock the candidates, skipping rows
// another relay holds, then lease them, in one transaction.
func (r *Relay) claimLocked(ctx context.Context, token string, until int64, in string, args []any) error {
	o := r.o
	tx, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("outbox: begin claim: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // after Commit: ErrTxDone
	var ids []any
	var id string
	err = sqlb.Each(ctx, tx, sqlb.NewQuery(o.sql("SELECT id FROM {t} WHERE "+claimWhere(in)+" FOR UPDATE SKIP LOCKED"), args, []any{&id}),
		func() error { ids = append(ids, id); return nil })
	if err != nil {
		return fmt.Errorf("outbox: claim: %w", err)
	}
	if len(ids) == 0 {
		return nil
	}
	list := "?" + strings.Repeat(", ?", len(ids)-1)
	if _, err := tx.ExecContext(ctx, o.sql("UPDATE {t} SET lease_token = ?, lease_until = ? WHERE id IN ("+list+")"),
		append([]any{token, until}, ids...)...); err != nil {
		return fmt.Errorf("outbox: lease claimed entries: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("outbox: commit claim: %w", err)
	}
	return nil
}

// delivered reports whether a start's error still means the run exists:
// nil, or ErrExists for the entry's own key (a second delivery). A key
// conflict (the key held by a run with another input) is not.
func delivered(err error) bool {
	return err == nil || errors.Is(err, workflow.ErrExists) && !errors.Is(err, workflow.ErrKeyConflict)
}

// deliver starts each claimed entry in order and returns how many the host
// took. It stops early, releasing the rest of the batch, when ctx ends or
// when the lease could run out during the next start.
func (r *Relay) deliver(ctx context.Context, batch []*entry, token string) (int, error) {
	o := r.o
	leaseEnd := o.clk.Now().Add(r.lease)
	sent := 0
	for i, e := range batch {
		if ctx.Err() != nil || o.clk.Now().Add(r.timeout).After(leaseEnd) {
			return sent, r.release(batch[i:], token)
		}
		opts, lerr := e.startOptions()
		if lerr != nil {
			o.log.Error("outbox: entry relayed without labels", "entry", e.id, "error", lerr)
		}
		sctx, cancel := context.WithTimeout(ctx, r.timeout)
		err := r.routes[e.flow].start(sctx, r.host, e.input, opts)
		cancel()
		if !delivered(err) && ctx.Err() != nil {
			// Stopping: the failure is the relay's, not the entry's.
			return sent, r.release(batch[i:], token)
		}
		if !delivered(err) {
			if ferr := r.fail(ctx, e, token, err); ferr != nil {
				return sent, ferr
			}
			continue
		}
		if _, err := o.db.ExecContext(context.WithoutCancel(ctx), o.sql("DELETE FROM {t} WHERE id = ? AND lease_token = ?"), e.id, token); err != nil {
			// The host has the run; the entry is sent again after the lease
			// and finds it by its kept key.
			return sent, fmt.Errorf("outbox: mark entry %s sent: %w", e.id, err)
		}
		sent++
	}
	return sent, nil
}

// fail records a failed start of e: due again after the backoff, or dead
// once WithMaxAttempts is reached.
func (r *Relay) fail(ctx context.Context, e *entry, token string, cause error) error {
	o := r.o
	attempts := e.attempts + 1
	status := statusPending
	dead := r.maxAttempts > 0 && attempts >= int64(r.maxAttempts)
	if dead {
		status = statusDead
		if r.onDead == nil {
			o.log.Error("outbox: entry is dead", "entry", e.id, "flow", e.flow, "attempts", attempts, "error", cause)
		}
	} else {
		o.log.Warn("outbox: start failed; will retry", "entry", e.id, "flow", e.flow, "attempts", attempts, "error", cause)
	}
	due := o.clk.Now().Add(r.backoff(attempts)).UnixNano()
	_, err := o.db.ExecContext(context.WithoutCancel(ctx), o.sql(`UPDATE {t} SET status = ?, attempts = ?, due = ?, last_err = ?, lease_token = NULL, lease_until = 0
		WHERE id = ? AND lease_token = ?`), status, attempts, due, cause.Error(), e.id, token)
	if err != nil {
		return fmt.Errorf("outbox: record failed entry %s: %w", e.id, err)
	}
	if dead && r.onDead != nil {
		r.onDead(context.WithoutCancel(ctx), e.dead(attempts, cause.Error()), cause)
	}
	return nil
}

// release hands entries back unclaimed so any relay takes them at once. It
// runs on a fresh context, because the relay's own may be done.
func (r *Relay) release(rest []*entry, token string) error {
	if len(rest) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	if _, err := r.o.db.ExecContext(ctx, r.o.sql("UPDATE {t} SET lease_token = NULL, lease_until = 0 WHERE lease_token = ?"), token); err != nil {
		return fmt.Errorf("outbox: release claimed entries: %w", err)
	}
	return nil
}

// releaseTimeout bounds the write that hands claimed entries back.
const releaseTimeout = 5 * time.Second
