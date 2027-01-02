package outbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
)

// What a relay does when no RelayOption says otherwise.
const (
	defaultPoll         = time.Second
	defaultBatch        = 100
	defaultLease        = time.Minute
	defaultStartTimeout = 10 * time.Second
	// The first backoff, and the longest: 1s, 2s, 4s and so on, up to 5m.
	defaultBackoffInitial = time.Second
	defaultBackoffMax     = 5 * time.Minute
)

// ErrAlreadyStarted is returned by the second Start of one relay, also after Stop:
// make a new one with NewRelay.
var ErrAlreadyStarted = errors.New("outbox: the relay is already started")

// RelayOption is an option of NewRelay.
type RelayOption func(*Relay) error

// WithPollInterval sets how often an idle relay looks for entries: those another
// process wrote, and those whose backoff ended (default one second). It must be above
// zero. In the process that writes, Relay.Notify makes the wait needless.
func WithPollInterval(d time.Duration) RelayOption {
	return func(r *Relay) error {
		r.poll = d
		return above(d, "poll interval")
	}
}

// WithBatchSize sets how many entries one claim takes at most (default 100, at least 1).
// A claim reads the inputs of its entries in one statement, which has 30 seconds: when they
// are too large for that, the relay logs it and halves its claims until they fit, down to one.
func WithBatchSize(n int) RelayOption {
	return func(r *Relay) error {
		if n < 1 {
			return fmt.Errorf("%w: a batch of %d entries", ErrInvalid, n)
		}
		r.batch = n
		return nil
	}
}

// WithLease sets for how long a claim keeps its entries from other relays (default one
// minute): when a relay dies, another takes them after this time. It must be longer
// than twice the start timeout by what the claim itself needs, which a slow database can
// make seconds. Beyond that it should cover the starts of a batch: an entry is started only
// while a start, and the question for its run, still fit in, and the others go back. The
// first entry of a claim is started all the same, so that a relay always gets on, and a
// warning in the log says that the lease is too short.
func WithLease(d time.Duration) RelayOption {
	return func(r *Relay) error {
		r.lease = d
		return above(d, "lease")
	}
}

// WithStartTimeout sets how long one start on the host may take (default 10 seconds).
// The start gets a context that ends then. One that returns without a run is a failure,
// and the entry is tried again. Code of the app that ignores its context, such as a start
// interceptor or a codec, is not cut off: until it returns this relay starts nothing else,
// its Stop waits, and another relay can take the entry and hang in the same code. It must be
// above zero.
func WithStartTimeout(d time.Duration) RelayOption {
	return func(r *Relay) error {
		r.timeout = d
		return above(d, "start timeout")
	}
}

// above refuses a time that is not above zero.
func above(d time.Duration, what string) error {
	if d <= 0 {
		return fmt.Errorf("%w: a relay's %s of %s", ErrInvalid, what, d)
	}
	return nil
}

// WithBackoff sets how long a failed entry waits: initial after the first failure,
// then twice as long each time, at most max (default one second, up to five minutes).
// A zero initial tries again at once. NewRelay refuses an initial below zero, and a
// max below initial.
func WithBackoff(initial, max time.Duration) RelayOption {
	return func(r *Relay) error {
		if initial < 0 || max < initial {
			return fmt.Errorf("%w: a backoff from %s to %s", ErrInvalid, initial, max)
		}
		r.initial, r.max = initial, max
		return nil
	}
}

// WithMaxAttempts makes an entry dead after n failed starts: no relay tries it again
// until Requeue. Zero, the default, tries for ever. An entry whose key no run may have
// (TriggerSpec.KeyColumn) is dead at its first start, whatever n is, and so is one whose input
// gives a limit key that no run may have ([workflow.Flow.LimitBy]), once the host says that
// it has no run of the entry.
func WithMaxAttempts(n int) RelayOption {
	return func(r *Relay) error {
		if n < 0 {
			return fmt.Errorf("%w: %d attempts", ErrInvalid, n)
		}
		r.maxAttempts = n
		return nil
	}
}

// DeadFunc hears of an entry that has just become dead, and why its last start failed.
// It hears once of each: a relay whose lease ended before it was through says nothing, and
// the relay that has the entry then does.
// The relay waits for it: hand slow work to another goroutine, and never call Relay.Stop in
// it, which waits for the relay. Stop does not cancel ctx. A relay that dies just
// before the call tells nobody, nor does one that got no answer in time when it saved that
// the entry is dead; ListDead has the entry. A panic in it is logged, and so is
// a runtime.Goexit.
type DeadFunc func(ctx context.Context, e DeadEntry, cause error)

// DropFunc hears of an entry that is done and started no run: cause is
// workflow.ErrExists when another run holds its key, workflow.ErrSkipped when the
// flow's limit was full and it says SkipWhenFull. The entry is deleted by then, so a
// relay that dies just before the call tells nobody. It runs as a DeadFunc does.
type DropFunc func(ctx context.Context, e DeadEntry, cause error)

// WithOnDropped sets who hears of the entries that started no run. Without it each is a
// warning in the log (WithLogger).
func WithOnDropped(fn DropFunc) RelayOption {
	return func(r *Relay) error {
		if fn == nil {
			return fmt.Errorf("%w: a nil DropFunc", ErrInvalid)
		}
		r.onDropped = fn
		return nil
	}
}

// WithOnDead sets who hears of the entries that become dead. Without it each is an error
// in the log (WithLogger).
func WithOnDead(fn DeadFunc) RelayOption {
	return func(r *Relay) error {
		if fn == nil {
			return fmt.Errorf("%w: a nil DeadFunc", ErrInvalid)
		}
		r.onDead = fn
		return nil
	}
}

// Relay starts the runs of committed entries on a host. Outbox.NewRelay makes one.
// Start keeps it running in the background; Flush relays once what is due. Its methods
// may be called from several goroutines.
type Relay struct {
	o           *Outbox
	host        workflow.Host
	routes      map[string]Route
	flows       []string // the names of the routed flows
	poll        time.Duration
	batch       int
	lease       time.Duration
	timeout     time.Duration
	initial     time.Duration
	max         time.Duration
	maxAttempts int
	onDead      DeadFunc
	onDropped   DropFunc
	turn        atomic.Uint64 // counts claims: each begins with another flow
	cut         atomic.Int64  // how many entries a claim takes after a batch too large to read; 0: batch
	quick       atomic.Int64  // how many claims in a row, since cut was set, were full and read fast

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	wake    chan struct{} // closed and replaced by Notify
	done    chan struct{} // closed when the loop exits
}

// NewRelay returns a relay that starts the entries of the flows in routes on host, an
// engine for one. It leaves the entries of other flows alone, for relays that have a
// Route for them. A route given twice, no route at all, or an option it cannot use is
// ErrInvalid; a flow that is not valid returns its own error.
func (o *Outbox) NewRelay(host workflow.Host, routes []Route, opts ...RelayOption) (*Relay, error) {
	if host == nil || len(routes) == 0 {
		return nil, fmt.Errorf("%w: NewRelay needs a host and at least one route", ErrInvalid)
	}
	r := &Relay{
		o:       o,
		host:    host,
		routes:  map[string]Route{},
		poll:    defaultPoll,
		batch:   defaultBatch,
		lease:   defaultLease,
		timeout: defaultStartTimeout,
		initial: defaultBackoffInitial,
		max:     defaultBackoffMax,
		wake:    make(chan struct{}),
	}
	for _, rt := range routes {
		if rt.start == nil {
			return nil, fmt.Errorf("%w: a route not made by outbox.Target", ErrInvalid)
		}
		if rt.err != nil {
			return nil, rt.err
		}
		if _, dup := r.routes[rt.flow]; dup {
			return nil, fmt.Errorf("%w: two routes for flow %s", ErrInvalid, rt.flow)
		}
		r.routes[rt.flow] = rt
		r.flows = append(r.flows, rt.flow)
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(r); err != nil {
			return nil, err
		}
	}
	if r.lease-r.timeout <= r.timeout { // twice the timeout may be more than a Duration holds
		return nil, fmt.Errorf("%w: the relay lease (%s) must exceed twice the start timeout (%s)", ErrInvalid, r.lease, r.timeout)
	}
	return r, nil
}

// Start relays in the background, on one goroutine, until ctx ends or Stop is called.
// What goes wrong there is logged (WithLogger). A relay starts once: a second call is
// ErrAlreadyStarted.
func (r *Relay) Start(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started {
		return ErrAlreadyStarted
	}
	r.started = true
	ctx, r.cancel = context.WithCancel(ctx)
	r.done = make(chan struct{})
	go r.loop(ctx)
	return nil
}

// Stop ends the relay and waits until it has, also for a start in flight: see
// WithStartTimeout for one that ignores its context. Entries it had claimed and not started
// are free for other relays at once. It may be called again, and before Start,
// where it does nothing. The relay waits for a DeadFunc and a DropFunc: one that
// calls Stop waits for itself for ever, so call it in another goroutine there.
func (r *Relay) Stop() {
	r.mu.Lock()
	cancel, done := r.cancel, r.done
	r.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	<-done
}

// Notify makes a started relay look for entries now and not at its next poll. Call it
// after the commit of a transaction that wrote some. It never waits.
func (r *Relay) Notify() {
	r.mu.Lock()
	defer r.mu.Unlock()
	close(r.wake)
	r.wake = make(chan struct{})
}

func (r *Relay) wakeCh() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.wake
}

// failedPause is how long a relay leaves the database alone after a pass that failed.
const failedPause = time.Second

func (r *Relay) loop(ctx context.Context) {
	defer close(r.done)
	for {
		wake := r.wakeCh()
		next := r.poll
		if _, err := r.Flush(ctx); err != nil && ctx.Err() == nil {
			r.o.log.Error("outbox: relay pass failed", "error", err)
			wake, next = nil, min(next, failedPause) // or a busy app would make it fail at each Notify
		}
		poll := r.o.clk.NewTimer(next)
		select {
		case <-ctx.Done():
			poll.Stop()
			return
		case <-wake:
		case <-poll.C():
		}
		poll.Stop()
	}
}

// Flush relays what is due now and returns how many entries are done: their run is
// started, or was there already, or is not wanted (DropFunc). A start that fails,
// panics or ends its goroutine is not an error here: the entry is tried again later. Flush ends when nothing
// is due any more, or when no entry got done in as many claims in a row as the relay has
// flows, so that each flow had the first place once. An error is one of the database, or
// why ctx ended: entries that are due may be left then.
func (r *Relay) Flush(ctx context.Context) (int, error) {
	total, idle, said := 0, 0, false
	for {
		mark := r.o.clk.Now() // taken before the claim, so the lease ends no earlier than mark.Add(r.lease)
		c, err := r.claim(ctx)
		if err != nil {
			return total, err
		}
		leaseEnd := mark.Add(r.lease)
		if !said && len(c.entries) > 0 && !r.fits(leaseEnd) {
			said = true // once for all claims of this Flush
			r.o.log.Warn("outbox: a claim left no time for a start: the relay starts one entry for each claim; give it a longer lease (WithLease)",
				"lease", r.lease, "start_timeout", r.timeout, "claim_took", r.o.clk.Now().Sub(mark))
		}
		n, all, err := r.deliver(ctx, c.entries, c.token, leaseEnd)
		total += n
		if idle++; n > 0 {
			idle = 0
		}
		switch {
		case err != nil:
			return total, err
		case ctx.Err() != nil: // it came to an end before it was through
			return total, context.Cause(ctx)
		case !c.full && all: // there was no more
			return total, nil
		case len(c.entries) > 0 && idle >= len(r.flows):
			return total, nil
		}
	}
}

// fits reports whether one more start and the question for its run can end before leaseEnd,
// by the running clock and by the wall clock: the first may stand still in a suspend.
func (r *Relay) fits(leaseEnd time.Time) bool {
	end := r.o.clk.Now().Add(2 * r.timeout)
	return !end.After(leaseEnd) && !end.Round(0).After(leaseEnd.Round(0))
}

// backoff is how long an entry waits after its n-th failed start.
func (r *Relay) backoff(n int64) time.Duration {
	d := r.initial
	for i := int64(1); i < n && d > 0; i++ {
		if d > r.max/2 { // twice d may be more than a Duration holds
			return r.max
		}
		d *= 2
	}
	return min(d, r.max)
}
