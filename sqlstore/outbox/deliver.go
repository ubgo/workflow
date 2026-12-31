package outbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/seal"
)

// claimSQL leases up to ? due pending entries of one flow whose lease is
// free (never taken, released, or expired with a dead relay), first due
// first, then first written. The index (status, flow, due, seq) serves the
// filter and the order, so a claim reads only the rows it takes: entries of
// other flows and the rest of the backlog are never scanned or sorted.
// Postgres locks the candidates with FOR UPDATE SKIP LOCKED, so concurrent
// relays pass over each other; SQLite has one writer, so the conditional
// UPDATE alone is enough.
func (o *Outbox) claimSQL() string {
	return o.base.SQL(`
		UPDATE {outboxes}
		SET lease_token = ?, lease_until = ?
		WHERE id IN (
			SELECT id FROM {outboxes}
			WHERE status = ? AND flow = ? AND due <= ? AND lease_until < ?
			ORDER BY due, seq
			LIMIT ?` + o.base.SkipLocked() + `)`)
}

// claim leases up to a batch of due entries to this relay and reads them.
// It claims one flow at a time and begins with a different flow at each
// claim, so a flow with a long backlog does not keep the others waiting.
// The time is read once, from the database (or WithClock), and the due
// check, the free-lease check and the lease end all use it.
func (r *Relay) claim(ctx context.Context) ([]*entry, string, error) {
	o := r.o
	now, err := o.now(ctx)
	if err != nil {
		return nil, "", err
	}
	token := randomID("obx")
	until := now + int64(r.lease)
	first := int(r.turn.Add(1) % uint64(len(r.flows)))
	left := int64(r.batch)
	for i := 0; i < len(r.flows) && left > 0; i++ {
		flow := r.flows[(first+i)%len(r.flows)]
		res, err := o.db.ExecContext(o.base.Whole(ctx), o.claimSQL(),
			token, until, // SET
			statusPending, flow, now, now, left)
		if err != nil {
			return nil, "", fmt.Errorf("outbox: claim: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, "", fmt.Errorf("outbox: claim: rows affected: %w", err)
		}
		left -= n
	}
	if left == int64(r.batch) {
		return nil, token, nil
	}
	var out []*entry
	var e entry
	q := o.base.SQL("SELECT " + entryCols + " FROM {outboxes} WHERE lease_token = ? ORDER BY due, seq")
	err = sqlb.Each(o.base.Whole(ctx), o.db, sqlb.NewQuery(q, []any{token}, e.targets()), func() error {
		row := e
		out = append(out, &row)
		return nil
	})
	if err != nil {
		return nil, "", fmt.Errorf("outbox: read claimed entries: %w", err)
	}
	return out, token, nil
}

// start starts e's run. dropped is why the entry is done without one: another
// run holds its key (ErrExists), or its flow's limit was full and says to skip
// then (ErrSkipped). The app calling Start would get the same answer and no
// run, and trying again later would start a run nobody expects by then. err is
// a failure: the entry is tried again. A key held by a run with another input
// (ErrKeyConflict) is one.
//
// An entry whose run is there was delivered before, by a relay that died or
// could not delete it, whatever the start answers now: a deploy may have
// changed what the flow accepts since then.
func (r *Relay) start(ctx context.Context, e *entry) (dropped, err error) {
	opts, lerr := e.startOptions()
	if lerr != nil {
		r.o.log.Error("outbox: entry relayed without labels", "entry", e.id, "error", lerr)
	}
	sctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	ref, err := r.routes[e.flow].start(seal.WithRun(sctx, string(e.run())), r.host, e.input, opts)
	if err == nil || ref.ID == e.run() {
		return nil, nil
	}
	if ctx.Err() != nil { // the relay stops: the entry goes back as it is
		return nil, err
	}
	ictx, stop := context.WithTimeout(ctx, r.timeout) // its own: the start may have used up the other
	defer stop()
	_, ierr := r.host.Info(ictx, workflow.RunRef{Flow: e.flow, ID: e.run()})
	noRun := errors.Is(err, workflow.ErrExists) && !errors.Is(err, workflow.ErrKeyConflict) || errors.Is(err, workflow.ErrSkipped)
	switch {
	case ierr == nil:
		return nil, nil
	case noRun && errors.Is(ierr, workflow.ErrNotFound):
		return err, nil
	case noRun: // nobody knows yet whether its run is there
		return nil, fmt.Errorf("%w; and its run could not be read: %w", err, ierr)
	}
	return nil, err
}

// deliver starts each claimed entry in order and returns how many are done
// (started, found started, or dropped). It stops early, releasing the rest of the batch, when ctx ends or
// when the lease could run out during the next start and the question for its run.
//
// leaseEnd is the batch's lease end on the relay's own clock, counted from
// before the claim read the time: the relay fences itself by it, a
// duration, so the database's clock is not needed for it.
func (r *Relay) deliver(ctx context.Context, batch []*entry, token string, leaseEnd time.Time) (int, error) {
	o := r.o
	sent := 0
	for i, e := range batch {
		if ctx.Err() != nil || o.clk.Now().Add(2*r.timeout).After(leaseEnd) {
			return sent, r.release(ctx, batch[i:], token)
		}
		dropped, err := r.start(ctx, e)
		if err != nil && ctx.Err() != nil {
			// Stopping: the failure is the relay's, not the entry's.
			return sent, r.release(ctx, batch[i:], token)
		}
		if err != nil {
			if ferr := r.fail(ctx, e, token, err); ferr != nil {
				return sent, ferr
			}
			continue
		}
		q := o.base.SQL("DELETE FROM {outboxes} WHERE id = ? AND lease_token = ?")
		if _, err := o.db.ExecContext(context.WithoutCancel(ctx), q, e.id, token); err != nil {
			// The host has the run; the entry is sent again after the lease
			// and finds it by its id.
			return sent, fmt.Errorf("outbox: mark entry %s sent: %w", e.id, err)
		}
		sent++
		if dropped != nil {
			r.drop(ctx, e, dropped)
		}
	}
	return sent, nil
}

// drop says that e is done and started no run.
func (r *Relay) drop(ctx context.Context, e *entry, cause error) {
	if r.onDropped != nil {
		r.onDropped(context.WithoutCancel(ctx), e.dead(e.attempts, ""), cause)
		return
	}
	r.o.log.Warn("outbox: entry started no run", "entry", e.id, "flow", e.flow, "error", cause)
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
	// The backoff counts from the database's time (or WithClock), read in
	// the statement itself.
	now, nowArgs := o.nowSQL()
	args := slices.Concat([]any{status, attempts}, nowArgs, []any{int64(r.backoff(attempts)), cause.Error(), e.id, token})
	_, err := o.db.ExecContext(context.WithoutCancel(ctx), o.base.SQL(`
		UPDATE {outboxes}
		SET status = ?, attempts = ?, due = `+now+` + ?, last_err = ?, lease_token = NULL, lease_until = 0
		WHERE id = ? AND lease_token = ?`), args...)
	if err != nil {
		return fmt.Errorf("outbox: record failed entry %s: %w", e.id, err)
	}
	if dead && r.onDead != nil {
		r.onDead(context.WithoutCancel(ctx), e.dead(attempts, cause.Error()), cause)
	}
	return nil
}

// release hands entries back unclaimed so any relay takes them at once. It
// outlives the relay's ctx, which may be done, and has releaseTimeout instead.
func (r *Relay) release(ctx context.Context, rest []*entry, token string) error {
	if len(rest) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	o := r.o
	q := o.base.SQL("UPDATE {outboxes} SET lease_token = NULL, lease_until = 0 WHERE lease_token = ?")
	if _, err := o.db.ExecContext(o.base.Whole(ctx), q, token); err != nil {
		return fmt.Errorf("outbox: release claimed entries: %w", err)
	}
	return nil
}

// releaseTimeout bounds the write that hands claimed entries back.
const releaseTimeout = 5 * time.Second
