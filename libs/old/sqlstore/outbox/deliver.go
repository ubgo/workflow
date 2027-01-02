package outbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/internal/storable"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// How a relay hands entries on (Flush does it until nothing is due):
//
//  1. claim gives due entries a lease: a token, and the time until which no
//     other relay takes them.
//  2. deliver starts the run of each: the entries of one flow after those of
//     another, in the order in which the claim took the flows, first due first within
//     a flow. When a start uses up its time, the rest of its flow goes last. It stops
//     early when the lease could end before the next start does, but never before the
//     first: a claim that took too long would otherwise start nothing, each time.
//  3. An entry that is done is deleted; one whose start failed waits for its
//     backoff, or is dead (fail). Each of these writes asks for the token, so a
//     relay that lost its lease changes nothing.
//
// A relay may die between the start and the delete. The entry is then relayed
// again, and the run is found by its id (entry.run).

// claimSQL gives the lease to the due entries of one flow that no relay has, first due
// first. The index (status, flow, due, seq) has them in this order, so a long backlog
// costs nothing. On Postgres it passes over the rows another relay is claiming.
func (o *Outbox) claimSQL() string {
	return o.base.SQL(`
		UPDATE {outboxes}
		SET lease_token = ?, lease_until = ?
		WHERE ` + o.base.IDInFree(`
			SELECT id FROM {outboxes}
			WHERE status = ? AND flow = ? AND due <= ? AND lease_until < ?
			ORDER BY due, seq
			LIMIT ?`))
}

// claimed is what one claim took.
type claimed struct {
	entries []*entry // those to deliver, in this order
	token   string   // of their lease
	full    bool     // it leased as many as it asked for, so there may be more
}

// claim takes up to a batch of due entries for this relay. Each claim begins with
// another flow, and the entries keep the order of the flows, so a flow with a long
// backlog or with slow starts does not keep the others waiting. The time is read once
// and serves as the end of the wait and the beginning of the lease. After an error it
// gives back what it has taken, or those entries would wait for the end of the lease.
func (r *Relay) claim(ctx context.Context) (c claimed, err error) {
	o := r.o
	var now int64
	err = r.ask(ctx, func(ctx context.Context) (err error) { now, err = o.now(ctx); return err })
	if err != nil {
		return claimed{}, err
	}
	taken := randomID("obx")
	defer func() {
		if err != nil {
			err = errors.Join(err, r.giveBack(ctx, taken))
		}
	}()
	until := storable.Later(now, r.lease)
	first := int(r.turn.Add(1) % uint64(len(r.flows)))
	size := r.size()
	left := int64(size)
	place := map[string]int{} // of each flow in this claim
	for i := 0; i < len(r.flows) && left > 0; i++ {
		flow := r.flows[(first+i)%len(r.flows)]
		place[flow] = i
		var n int64
		err := r.ask(ctx, func(ctx context.Context) (err error) {
			n, err = o.exec(ctx, o.claimSQL(),
				taken, until, // SET
				statusPending, flow, now, now, left)
			return err
		})
		if err != nil {
			return claimed{}, fmt.Errorf("outbox: claim: %w", err)
		}
		left -= n
	}
	if left == int64(size) {
		return claimed{}, nil
	}
	c.token = taken
	var e entry
	began := o.clk.Now()
	q := o.base.SQL("SELECT " + entryCols + " FROM {outboxes} WHERE lease_token = ? ORDER BY due, seq")
	err = r.ask(ctx, func(ctx context.Context) error {
		return o.read(ctx, func(ctx context.Context, db dbx.Conn) error {
			c.entries = nil
			return sqlb.Each(ctx, db, sqlb.NewQuery(q, []any{taken}, e.targets()), func() error {
				c.entries = append(c.entries, e.row())
				return nil
			})
		})
	})
	if err != nil {
		return claimed{}, fmt.Errorf("outbox: read claimed entries: %w", r.smaller(size, err))
	}
	c.full = left == 0
	r.larger(size, c.full, o.clk.Now().Sub(began))
	if c.entries, err = r.readable(ctx, c.entries, taken); err != nil {
		return claimed{}, err
	}
	slices.SortStableFunc(c.entries, func(a, b *entry) int { return cmp.Compare(place[a.flow], place[b.flow]) })
	return c, nil
}

// size is how many entries the next claim takes at most: WithBatchSize, or fewer after a
// batch that could not be read in time.
func (r *Relay) size() int {
	if n := int(r.cut.Load()); n > 0 {
		return n
	}
	return r.batch
}

// smaller halves the claims after one of size entries whose read came to its limit, and
// says so in the error. The inputs of a batch may be more than the connection brings in
// that time, and the same batch claimed again would never be read.
func (r *Relay) smaller(size int, err error) error {
	if !errors.Is(err, errNoAnswer) {
		return err
	}
	r.quick.Store(0)
	if size == 1 {
		return fmt.Errorf("%w; the claim took one entry alone, whose input may be too large for the connection", err)
	}
	r.cut.Store(int64(size / 2))
	return fmt.Errorf("%w; the next claim takes %d entries and not %d: if their inputs are large, set a smaller WithBatchSize", err, size/2, size)
}

// larger doubles the claims again, up to WithBatchSize, once as many full ones in a row as
// the relay has flows were each read in a small part of its time. Batches twice as large
// then fit in too, those of each flow: one claim alone may be of a flow with small inputs,
// and the flow with the large ones comes next.
func (r *Relay) larger(size int, full bool, took time.Duration) {
	if size == r.batch {
		return
	}
	if !full || took >= claimTimeout/4 {
		r.quick.Store(0)
		return
	}
	if r.quick.Add(1) >= int64(len(r.flows)) {
		r.quick.Store(0)
		r.cut.Store(int64(min(2*size, r.batch)))
	}
}

// readable takes out the entries that cannot be read, and names each in the log. They
// lose the token and keep the end of their lease, so that they take no place from the
// others until then, whatever is given back. After that a claim looks at them again.
func (r *Relay) readable(ctx context.Context, all []*entry, token string) (good []*entry, err error) {
	for _, e := range all {
		if e.bad == nil {
			good = append(good, e)
			continue
		}
		r.o.log.Error("outbox: an entry cannot be read and starts nothing", "entry", e.id, "flow", e.flow, "error", e.bad)
		if _, err := r.write(ctx, "UPDATE {outboxes} SET lease_token = NULL WHERE id = ? AND lease_token = ?", e.id, token); err != nil {
			return nil, fmt.Errorf("outbox: pass over entry %s: %w", e.id, err)
		}
	}
	return good, nil
}

// ask gives one statement of a claim its time limit. The ctx of a relay that runs in the
// background ends only at Stop, and a connection that breaks may say nothing: without a
// limit the relay would wait on it for as long as the system keeps it, with nothing in
// the log, also when the database is back.
func (r *Relay) ask(ctx context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeoutCause(ctx, claimTimeout, errNoAnswer)
	defer cancel()
	err := fn(ctx)
	return hostkit.WhyEnded(context.Cause(ctx), err)
}

// claimTimeout bounds each statement of a claim. The last one brings the inputs of a
// whole batch.
const claimTimeout = 30 * time.Second

var errNoAnswer = fmt.Errorf("the database did not answer within %s: %w", claimTimeout, context.DeadlineExceeded)

// start starts e's run. With both results nil the run is there. dropped says why the
// entry is done without a run: Start would have told the app the same, and to try
// again later would start a run nobody expects by then. err is a failure, to be tried
// again; a key that a run with another input holds is one. It notes in e when one of the
// two calls used up its time.
func (r *Relay) start(ctx context.Context, e *entry) (dropped, err error) {
	opts, lerr := e.startOptions()
	if lerr != nil {
		r.o.log.Error("outbox: entry relayed without labels", "entry", e.id, "error", lerr)
	}
	sctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var ref workflow.RunRef
	err = r.guard("the start", func() (err error) {
		ref, err = r.routes[e.flow].start(seal.WithRun(sctx, string(e.run())), r.host, e.input, opts)
		return err
	})
	e.slow = sctx.Err() != nil
	if err == nil && ref.ID == "" { // a host of the app's own, maybe: nobody knows of a run
		err = fmt.Errorf("%w: the host started entry %s and named no run", workflow.ErrMisuse, e.id)
	}
	if err == nil || ref.ID == e.run() {
		return nil, nil
	}
	// Whatever the host answers, an entry whose run is there is done: a relay
	// started it and could not delete the entry, and since then a deploy may
	// have changed what the flow accepts.
	if ctx.Err() != nil { // the relay stops: deliver gives the entry back
		return nil, err
	}
	ictx, stop := context.WithTimeout(ctx, r.timeout) // its own: the start may have used up the other
	defer stop()
	ierr := r.guard("the read of the run", func() error {
		_, err := r.host.Info(ictx, workflow.RunRef{Flow: e.flow, ID: e.run()})
		return err
	})
	e.slow = e.slow || ictx.Err() != nil
	noRun := errors.Is(err, workflow.ErrExists) && !errors.Is(err, workflow.ErrKeyConflict) || errors.Is(err, workflow.ErrSkipped)
	switch {
	case ierr == nil:
		return nil, nil
	case noRun && errors.Is(ierr, workflow.ErrNotFound):
		return err, nil
	case noRun: // whether its run is there is not known, so the entry stays
		return nil, fmt.Errorf("%w; and its run could not be read: %w", err, ierr)
	case hostkit.IsLimitKeyError(err) && !errors.Is(ierr, workflow.ErrNotFound): // nor here, and with %v the entry is not dead for it
		return nil, fmt.Errorf("%v; and its run could not be read: %w", err, ierr)
	}
	return nil, err
}

// guard calls code of the app, or code that calls it: the decode of an input, a start
// interceptor, a codec, a DeadFunc. A panic there is an error that names what panicked.
// On the goroutine of a relay it would end the process with all its workers, and again
// after each restart, since nothing about the entry would be saved. The call has a
// goroutine of its own and guard waits for it: code that ends its goroutine
// (runtime.Goexit) would end the relay without a word, and that is an error too. Where a
// panic came from is in the log alone, since the error is saved with the entry.
func (r *Relay) guard(what string, call func() error) error {
	ended := make(chan error, 1)
	go func() {
		err := fmt.Errorf("outbox: %s ended its goroutine (runtime.Goexit)", what)
		defer func() { ended <- err }()
		defer func() {
			if v := recover(); v != nil {
				err = fmt.Errorf("outbox: %s panicked: %v", what, v)
				r.o.log.Error("outbox: code of the app panicked", "error", err, "stack", string(stackOf(v)))
			}
		}()
		err = call()
	}()
	return <-ended
}

// stackOf is where the panic v came from, for the function that recovered it. The engine
// raises a panic of an interceptor again at its caller, as a value that knows its own stack.
func stackOf(v any) (stack []byte) {
	stack = debug.Stack()
	defer func() { _ = recover() }() // v may be the app's
	if s, ok := v.(interface{ Stack() []byte }); ok {
		if own := s.Stack(); len(own) > 0 {
			stack = own
		}
	}
	return stack
}

// deliver starts the run of each entry and returns how many are done, and whether it
// came to each of them. When ctx ends, or the lease could end before one more start and
// the question for its run, it gives the rest back. The first entry is started whatever is
// left of the lease, once the lease was renewed for it: this relay may have stood still, and
// another have started the entry since, whose run may be pruned by now. leaseEnd is on this
// process's clock, and no later than the end the database has.
func (r *Relay) deliver(ctx context.Context, batch []*entry, token string, leaseEnd time.Time) (sent int, all bool, err error) {
	for i, e := range batch {
		if ctx.Err() != nil || i > 0 && !r.fits(leaseEnd) {
			return sent, false, r.release(ctx, batch[i:], token)
		}
		if !r.fits(leaseEnd) {
			mine, err := r.renew(ctx, e, token)
			if err != nil {
				return sent, false, errors.Join(err, r.giveBack(ctx, token))
			}
			if !mine {
				r.lost(e)
				continue
			}
		}
		if err := e.checkKey(); err != nil {
			if ferr := r.fail(ctx, e, token, err, true); ferr != nil {
				return sent, false, errors.Join(ferr, r.giveBack(ctx, token))
			}
			continue
		}
		dropped, err := r.start(ctx, e)
		if e.slow {
			last(batch[i+1:], e.flow)
		}
		if err != nil && ctx.Err() != nil {
			// The relay stops: this is no failure of the entry.
			return sent, false, r.release(ctx, batch[i:], token)
		}
		if err != nil {
			if ferr := r.fail(ctx, e, token, err, hostkit.IsLimitKeyError(err)); ferr != nil {
				return sent, false, errors.Join(ferr, r.giveBack(ctx, token))
			}
			continue
		}
		n, err := r.write(ctx, "DELETE FROM {outboxes} WHERE id = ? AND lease_token = ?", e.id, token)
		if err != nil {
			// The run is there. The entry is relayed again and finds it. It goes back
			// with the rest, or they would wait for the end of the lease.
			err = fmt.Errorf("outbox: mark entry %s sent: %w", e.id, err)
			return sent, false, errors.Join(err, r.giveBack(ctx, token))
		}
		if n == 0 {
			r.lost(e)
			continue
		}
		sent++
		if dropped != nil {
			r.drop(ctx, e, dropped)
		}
	}
	return sent, true, nil
}

// renew begins the lease of e again. mine is false when another relay has e or was
// through with it.
func (r *Relay) renew(ctx context.Context, e *entry, token string) (mine bool, err error) {
	until, args := r.o.laterSQL(r.lease)
	n, err := r.write(ctx, "UPDATE {outboxes} SET lease_until = "+until+" WHERE id = ? AND lease_token = ?", append(args, e.id, token)...)
	if err != nil {
		return false, fmt.Errorf("outbox: renew the lease of entry %s: %w", e.id, err)
	}
	return n > 0, nil
}

// last moves the entries of flow behind the others.
func last(rest []*entry, flow string) {
	slices.SortStableFunc(rest, func(a, b *entry) int {
		return cmp.Compare(dbx.BoolInt(a.flow == flow), dbx.BoolInt(b.flow == flow))
	})
}

// lost notes that another relay has e, or had it and was through with it, since the lease of
// this one ended first. That relay finds what became of the start, and it alone tells the app.
func (r *Relay) lost(e *entry) {
	r.o.log.Warn("outbox: the lease ended before the entry was done; another relay has it or had it", "entry", e.id, "flow", e.flow)
}

// drop tells the app that e is done and started no run.
func (r *Relay) drop(ctx context.Context, e *entry, cause error) {
	if r.onDropped != nil {
		r.tell(ctx, "OnDropped", r.onDropped, e.dead(e.attempts, ""), cause)
		return
	}
	r.o.log.Warn("outbox: entry started no run", "entry", e.id, "flow", e.flow, "error", cause)
}

// tell calls a function of the app about an entry whose end is saved. One that does not
// return, since it panics, is logged and changes nothing.
func (r *Relay) tell(ctx context.Context, name string, fn func(context.Context, DeadEntry, error), e DeadEntry, cause error) {
	err := r.guard(name, func() error { fn(context.WithoutCancel(ctx), e, cause); return nil })
	if err != nil {
		r.o.log.Error("outbox: a function of the app did not return", "entry", e.ID, "flow", e.Flow, "error", err)
	}
}

// unsavedText stands for the error of a start when the database refuses its text.
const unsavedText = "the start failed; the database refused the text of the error, which is in the log"

// fail writes down that e's start failed: it is due again after the backoff, or dead when
// it has failed WithMaxAttempts times, or when no later start can go better (forGood).
// Nobody hears of it before it is saved, and nobody when another relay has the entry by
// then. The failure counts whatever its text is: an entry whose failure is not saved would
// come first again at each poll, and the entries behind it would never start.
//
// The entry keeps the token of this lease, which is over, until a claim or a Requeue: a
// save whose answer was lost so changes the same row when it is sent again.
func (r *Relay) fail(ctx context.Context, e *entry, token string, cause error, forGood bool) error {
	o := r.o
	attempts := e.attempts + 1
	status := statusPending
	dead := forGood || r.maxAttempts > 0 && attempts >= int64(r.maxAttempts)
	if dead {
		status = statusDead
	}
	due, dueArgs := o.laterSQL(r.backoff(attempts))
	save := func(text string) (int64, error) {
		args := slices.Concat([]any{status, attempts}, dueArgs, []any{text, e.id, token})
		return r.write(ctx, `
			UPDATE {outboxes}
			SET status = ?, attempts = ?, due = `+due+`, last_err = ?, lease_until = 0
			WHERE id = ? AND lease_token = ?`, args...)
	}
	text := storable.Text(cause.Error())
	n, err := save(text)
	if answers(err) { // the connection may have broken, before the write or after it
		if n, err = save(text); answers(err) { // twice, so it may be the text
			refused := err
			if n, err = save(unsavedText); n > 0 {
				text = unsavedText
				o.log.Warn("outbox: the text of a failed start was refused", "entry", e.id, "error", refused)
			}
		}
	}
	if err != nil {
		o.log.Warn("outbox: start failed, and that could not be saved", "entry", e.id, "flow", e.flow, "attempts", attempts, "error", cause)
		return fmt.Errorf("outbox: record failed entry %s: %w", e.id, err)
	}
	switch {
	case n == 0:
		r.lost(e)
	case !dead:
		o.log.Warn("outbox: start failed; will retry", "entry", e.id, "flow", e.flow, "attempts", attempts, "error", cause)
	case r.onDead == nil:
		o.log.Error("outbox: entry is dead", "entry", e.id, "flow", e.flow, "attempts", attempts, "error", cause)
	default:
		r.tell(ctx, "OnDead", r.onDead, e.dead(attempts, text), cause)
	}
	return nil
}

// answers reports whether err is the answer of a database that is there. One that said
// nothing in its time is not asked again at once.
func answers(err error) bool { return err != nil && !errors.Is(err, context.DeadlineExceeded) }

// release gives back the rest of a batch.
func (r *Relay) release(ctx context.Context, rest []*entry, token string) error {
	if len(rest) == 0 {
		return nil
	}
	return r.giveBack(ctx, token)
}

// giveBack ends the lease of every entry that has the token, so that any relay takes
// them at once.
func (r *Relay) giveBack(ctx context.Context, token string) error {
	if _, err := r.write(ctx, "UPDATE {outboxes} SET lease_token = NULL, lease_until = 0 WHERE lease_token = ?", token); err != nil {
		return fmt.Errorf("outbox: release claimed entries: %w", err)
	}
	return nil
}

// write sends a statement about entries this relay has, and returns how many it changed:
// none when the lease ended and another relay took them. It is also sent when ctx has
// ended, because the relay stops, and has a time limit of its own: a database that does
// not answer must not hold up Stop.
func (r *Relay) write(ctx context.Context, q string, args ...any) (int64, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer cancel()
	return r.o.exec(ctx, r.o.base.SQL(q), args...)
}

// writeTimeout bounds each write of a relay about the entries it has.
const writeTimeout = 5 * time.Second
