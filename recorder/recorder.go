package recorder

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Recorder turns what an engine observes into Store writes. Its Observer
// never blocks; Run writes what it buffered. Nothing runs until Run.
type Recorder struct {
	store   Store
	opt     options
	queue   chan item
	running atomic.Bool
	dropped atomic.Int64
	unsaid  atomic.Int64 // drops not yet told to WithOnError
	failed  atomic.Int64
	written atomic.Int64
	drain   time.Duration // shutdownDrain; tests shorten it
}

// shutdownDrain bounds the writes of what is still buffered when Run's ctx
// ends: a dead store would otherwise hold the app for its own bound once per
// buffered notice. It is real time, as a store's bound is.
const shutdownDrain = 10 * time.Second

// item is one buffered notice, or a flush marker.
type item struct {
	o     workflow.Observed
	at    time.Time
	flush chan struct{}
}

// New makes a recorder over a store.
func New(store Store, opts ...Option) (*Recorder, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: recorder: no store", workflow.ErrMisuse)
	}
	o := newOptions(opts)
	return &Recorder{store: store, opt: o, queue: make(chan item, o.buffer), drain: shutdownDrain}, nil
}

// Store is the recorder's store.
func (r *Recorder) Store() Store { return r.store }

// Observer is the recorder as a workflow.Observer: engine.Observe(rec.Observer())
// or workflow.Observe for RunInline. It stamps the notice with the
// recorder's clock and hands it to the writer; when the buffer is full the
// notice is dropped and counted, and the writer tells WithOnError later, so no
// app code runs on the engine's goroutine. A notice with neither a record nor
// a status (a pass that ended without settling: Left set, Status "") has
// nothing to write and is skipped before the buffer.
func (r *Recorder) Observer() workflow.Observer {
	return func(o workflow.Observed) {
		if o.Record.Key == "" && o.Status == "" {
			return
		}
		select {
		case r.queue <- item{o: o, at: r.opt.clock.Now()}:
		default:
			r.dropped.Add(1)
			r.unsaid.Add(1)
		}
	}
}

// tellDrops tells WithOnError of the notices dropped since it last did.
func (r *Recorder) tellDrops() {
	if n := r.unsaid.Swap(0); n > 0 {
		r.opt.fail(OpDrop, fmt.Errorf("%w (%d notices)", ErrDropped, n))
	}
}

// Run writes buffered notices until ctx ends, then writes what is still
// buffered, for at most 10 seconds, and returns nil. What is left after that is
// dropped, counted and told to WithOnError, and the Reconciler fills the gap.
// The end of ctx cancels no write under way: that one may take the store's own
// bound on top of the 10 seconds, so a store must have one. One Run at a time: a
// second returns ErrMisuse.
func (r *Recorder) Run(ctx context.Context) error {
	if !r.running.CompareAndSwap(false, true) {
		return fmt.Errorf("%w: recorder: Run is already running", workflow.ErrMisuse)
	}
	defer r.running.Store(false)
	// ctx only says when to stop. No write is made with it: the select below
	// may pick a notice after ctx ended, and a write under way when it ends
	// would be lost.
	wctx := context.WithoutCancel(ctx)
	for {
		select {
		case it := <-r.queue:
			if ctx.Err() != nil { // the select picks at random: this one is within the bound too
				r.finish(wctx, it)
				return nil
			}
			r.handle(wctx, it)
		case <-ctx.Done():
			r.finish(wctx)
			return nil
		}
	}
}

// finish writes the items already taken and then what the buffer holds, until
// the drain bound, and drops the rest.
func (r *Recorder) finish(ctx context.Context, taken ...item) {
	defer r.tellDrops()
	ctx, cancel := context.WithTimeout(ctx, r.drain)
	defer cancel()
	for _, it := range taken {
		r.handle(ctx, it)
	}
	for ctx.Err() == nil {
		select {
		case it := <-r.queue:
			r.handle(ctx, it)
		default:
			return
		}
	}
	for {
		select {
		case it := <-r.queue:
			if it.flush != nil { // not written: its Flush waits for its own ctx
				continue
			}
			r.dropped.Add(1)
			r.unsaid.Add(1)
		default:
			return
		}
	}
}

// Flush waits until every notice buffered before it was written (or failed).
// It needs Run to be running: without it Flush waits until ctx ends.
func (r *Recorder) Flush(ctx context.Context) error {
	done := make(chan struct{})
	select {
	case r.queue <- item{flush: done}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats counts what the recorder did since it was made.
type Stats struct {
	Written int64 // notices written
	Failed  int64 // notices whose write failed
	Dropped int64 // notices dropped on a full buffer, or left at shutdown
}

// Stats reads the counters.
func (r *Recorder) Stats() Stats {
	return Stats{Written: r.written.Load(), Failed: r.failed.Load(), Dropped: r.dropped.Load()}
}

// handle writes one notice.
func (r *Recorder) handle(ctx context.Context, it item) {
	r.tellDrops()
	if it.flush != nil {
		close(it.flush)
		return
	}
	op, err := r.write(ctx, it)
	if err != nil {
		r.failed.Add(1)
		r.opt.fail(op, fmt.Errorf("recorder: run %s: %w", it.o.Run, err))
		return
	}
	r.written.Add(1)
}

// write turns a notice into one store write.
func (r *Recorder) write(ctx context.Context, it item) (WriteOp, error) {
	o := it.o
	if o.Record.Key == "" {
		w := RunWrite{Run: r.runOf(o, it.at), Kind: FromNotice, Wrote: r.opt.clock.Now()}
		return OpRun, r.store.PutRun(ctx, w)
	}
	return OpCalls, r.store.PutCalls(ctx, o.Run, []Call{r.opt.call(o.Run, o.Flow, o.Instance, o.Record, it.at)})
}

// runOf is what a status notice knows of its run.
func (r *Recorder) runOf(o workflow.Observed, at time.Time) Run {
	// Generation and Attempt stay unknown (0) though the notice carries
	// them: only a copy sets them (MergeRun)
	w := Run{ID: o.Run, Flow: o.Flow, Version: o.Version, Instance: o.Instance, Status: o.Status, At: at, Created: at}
	if o.Status == journal.RunContinued && o.Next != "" {
		w.Instance = o.Next
	}
	if o.Err != nil {
		w.Err = r.opt.errText(o.Flow, "", o.Err.Error(), o.Code)
	}
	if o.Status.Stopped() {
		w.Ended = at
	}
	return w
}
