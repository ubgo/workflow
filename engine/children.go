package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// startChunk is how many children one Create makes at first, and startChunkMost how many
// it makes on a store that is fast (partSize). Each Create has to end within a third of a
// lease: a store may lock the row of the parent while it writes them, and the renewal of
// the pass waits for that lock. Between two Creates the pass renews its lease, so a group
// of any size can be started, and a pass that crashed continues from the children that are
// saved. A store needs a few milliseconds for a child, more for big inputs: those end a
// part early (startBytes). When one part takes longer than the lease all the same, every
// pass begins the start again; the log says so (cutOff).
const (
	startChunk     = 100
	startChunkMost = 500
)

// startBytes is how many bytes of inputs one Create takes. A child whose own input has
// more is a part alone, so an input that is too big for its time is the only one that
// can hold up the start.
const startBytes = 1 << 20

// partSize is how many children the Create after one of n takes, which took so long: twice
// as many after one under a thirtieth of the lease, as many after one under a tenth, so
// that a part on a store that turns three times slower still ends within a third of it.
// After a slower one it begins again with the least. So it does after a part that found
// children there, or ones that cannot start: they cost little, and say nothing of what a
// new one takes.
func partSize(n int, took, lease time.Duration, cs []backend.Created) int {
	made := func(c backend.Created) bool { return !c.Existing && !c.Unstarted && !c.Stopping }
	for _, c := range cs {
		if !made(c) {
			return startChunk
		}
	}
	switch {
	case took >= lease/10:
		return startChunk
	case took < lease/30:
		n = min(2*n, startChunkMost)
	}
	return max(startChunk, n) // n is small when its inputs were big
}

// partOf is how many of runs the next Create takes: at least one, and at most so many.
func partOf(runs []backend.NewRun, most int) (n int) {
	for size := 0; n < min(len(runs), most); n++ {
		if size += len(runs[n].Input); n > 0 && size > startBytes {
			break
		}
	}
	return n
}

// starter starts the children of one pass's Call or Spawn as runs of their
// own, in parts (partOf). The backend links each child to its parent's call in
// the write that creates it, and finds the children a call made again
// already started.
type starter struct {
	e      *Engine
	parent backend.RunRow
	slow   *atomic.Pointer[slowWrite] // the pass's: where a Create too big for its time is kept
}

// StartChildren implements journal.Starter.
func (s *starter) StartChildren(ctx context.Context, req journal.SpawnRequest) error {
	if len(req.Items) == 0 { // an empty group is done at once
		rec := journal.Record{ID: req.Address.GroupSignal(), Output: []byte(`{"Children":[]}`), DeliveryID: req.Address.DoneDelivery()} // the backend stamps it
		_, err := bounding{s.e}.Deliver(ctx, req.Parent, rec)
		return err
	}
	runs := make([]backend.NewRun, 0, len(req.Items))
	for i, it := range req.Items {
		nr, err := s.child(ctx, req, i, it)
		if err != nil {
			return err
		}
		runs = append(runs, nr)
	}
	unfitFirst(runs)
	var stopping string
	for made, most := 0, startChunk; made < len(runs); {
		part := runs[made : made+partOf(runs[made:], most)]
		if err := ctx.Err(); err != nil {
			s.cutOff(ctx, err, made, len(runs))
			return err
		}
		began := s.e.opt.clock.Now()
		cs, err := call(ctx, s.e, "Create", func(ctx context.Context) ([]backend.Created, error) { return s.e.be.Create(ctx, part...) })
		if err != nil {
			if errors.Is(err, journal.ErrTooSlow) { // when the pass loses its lease meanwhile, its end says only that
				s.slow.Store(&slowWrite{err: err, call: req.Address.Key})
			}
			s.cutOff(ctx, err, made, len(runs))
			return err
		}
		made += len(part)
		most = partSize(len(part), s.e.opt.clock.Now().Sub(began), s.e.opt.lease, cs)
		s.e.noticeCreated(part, cs)
		s.e.wake.notify()
		for i, c := range cs {
			if c.Stopping && stopping == "" {
				stopping = part[i].Key
			}
		}
	}
	if stopping != "" {
		return fmt.Errorf("%w: child %s", journal.ErrStopping, stopping)
	}
	return nil
}

// unfitFirst puts the children whose input their flow cannot read before the
// others: the store refuses the write that would start one, and then no child may
// have started in a part before it.
func unfitFirst(runs []backend.NewRun) {
	slices.SortStableFunc(runs, func(a, b backend.NewRun) int {
		switch {
		case (a.Unfit != nil) == (b.Unfit != nil):
			return 0
		case a.Unfit != nil:
			return -1
		}
		return 1
	})
}

// cutOff writes to the log that a pass lost its lease while it started a group.
// The next pass continues from the children that are saved, but when one part
// never fits into the lease, only this line shows it.
func (s *starter) cutOff(ctx context.Context, err error, made, all int) {
	cause := context.Cause(ctx) // a renewal found it, and err says only that the pass was stopped
	if errors.Is(cause, errLeaseFenced) || errors.Is(cause, journal.ErrLeaseLost) || errors.Is(err, journal.ErrLeaseLost) {
		s.e.logf(slog.LevelWarn, "the pass lost its lease while it started children; the next one goes on from those that are there. If this comes again and again, use a longer Lease", "run", s.parent.ID, "flow", s.parent.Flow, "started", made, "of", all)
	}
}

// interceptChild passes one child through the interceptors. The child is
// created with its group, in one write, after all of them passed, so nothing is
// made here and next answers the ref the child will have. What the interceptor
// returns counts, also after next: refuses says when it is a no to the child.
func (e *Engine) interceptChild(ctx context.Context, nr *backend.NewRun, input []byte, parent workflow.RunRef) error {
	if len(e.opt.startIntercept) == 0 {
		return nil
	}
	req := madeRequest(nr, input)
	req.Parent = parent
	bctx, cancel := e.bounded(ctx)
	defer cancel()
	reached, err := e.interceptMade(bctx, nr, req, func(context.Context) (workflow.RunID, error) { return nr.ID, nil })
	if err == nil && !reached {
		err = fmt.Errorf("%w: a StartInterceptor returned without calling next for a child of %s", workflow.ErrMisuse, parent.ID)
	}
	return outOfTime(ctx, bctx, err)
}

// refuses reports whether an interceptor's error is its no to a child, which
// then never starts: a panic, a stopped pass, an answer after its time and an
// interceptor that broke its contract (ErrMisuse) are not.
func refuses(ctx context.Context, err error) bool {
	return ctx.Err() == nil && !errors.Is(err, errPanicked) && !errors.Is(err, errOutOfTime) && !errors.Is(err, workflow.ErrMisuse)
}

// child is one child as the backend writes it.
func (s *starter) child(ctx context.Context, req journal.SpawnRequest, i int, it journal.SpawnItem) (backend.NewRun, error) {
	size := len(req.Items)
	if req.Call {
		size = 0
	}
	version, queue, byRef := 0, req.Queue, false
	d, defined := req.Child.(workflow.Definition)
	if defined {
		version = d.Version() // 0 for a Ref defined without Version: the flow's current version
		set := hostkit.SettingsOf(d)
		if byRef = !set.Body; queue == "" {
			// the flow's own, as for a Start; a worker of that queue alone may serve it
			queue = set.Queue
		}
	}
	codec := s.e.opt.codec
	nr := backend.NewRun{
		ID:           journal.NewRunID(),
		Flow:         req.Child.Name(),
		Key:          it.Key,
		Instance:     journal.NewInstanceID(),
		LibraryKey:   true,
		Codec:        codec.Name(),
		Writer:       req.Writer,
		KeyHash:      req.KeyHash,
		Version:      version,
		FlowDefaults: byRef,
		Dry:          req.DryRun,
		Labels:       maps.Clone(req.ParentTags),
		Queue:        queue,
		Priority:     s.parent.Priority, // a parent that waits for a child of a lower one waits behind all others
		KeepDone:     req.KeepDone,
		DropSignals:  req.DropSignals,
		Parent: &journal.Parent{
			Run:      req.Parent,
			Address:  req.Address.String(),
			Identity: it.Identity,
			Index:    i,
			Size:     size,
			Each:     req.Each,
			Counts:   req.Counts,
			Detached: req.Detached,
		},
		ParentLease: req.Lease,
		MadeBy:      req.Parent,
	}
	if nr.KeyHash == "" {
		nr.KeyHash = hostkit.KeyHashScheme(codec)
	}
	if nr.Queue != "" && !s.e.Has(backend.CapQueue) {
		// a child's queue is a placement hint a backend without queues runs anywhere
		nr.Queue = ""
	}
	var err error
	if nr.InputFP, err = hostkit.Fingerprint(ctx, codec, nr.KeyHash, it.Input); err != nil {
		return backend.NewRun{}, err
	}
	if defined {
		// a mismatch of code, no refusal: it counts only where the child would run
		if err := d.CheckInput(it.Input); err != nil {
			nr.Unfit = s.e.saved(err)
			return nr, nil
		}
		if err := s.checkChild(&nr, d, it.Input); err != nil {
			nr.Refused = s.e.saved(err) // the child's own flow says no, a misuse of it included
			return nr, nil
		}
	}
	if err := s.e.interceptChild(ctx, &nr, it.Input, workflow.RunRef{Flow: s.parent.Flow, ID: req.Parent}); err != nil {
		if !refuses(ctx, err) {
			return backend.NewRun{}, err
		}
		nr.Refused = s.e.saved(err)
		return nr, nil
	}
	// sealed last: a codec may pick its key by the labels the interceptors settled
	if err := s.e.sealInput(ctx, &nr, it.Input); err != nil {
		return backend.NewRun{}, err
	}
	return nr, nil
}

// checkChild sets a child's limit keys. A full limit makes the child queue,
// whatever SkipWhenFull says: a parent that starts a child wants it done.
func (s *starter) checkChild(nr *backend.NewRun, d workflow.Definition, input []byte) error {
	keys, err := limitKeysOf(d, input)
	if err != nil {
		return err
	}
	for i := range keys {
		keys[i].SkipWhenFull = false
	}
	return s.e.limitStart(nr, keys)
}

// CancelChild implements journal.Starter: a Call's timeout asks its child to
// stop. A child that is gone or ended has nothing to stop. The row is read right
// before the cancel, so a pass that froze past its lease does not stop the child
// of a later attempt, but for a freeze between the two.
func (s *starter) CancelChild(ctx context.Context, child journal.ChildRef, at journal.Address) error {
	row, err := call(ctx, s.e, "Get", func(ctx context.Context) (backend.RunRow, error) {
		return s.e.be.Get(ctx, workflow.RunRef{Flow: child.Flow, ID: child.ID, Key: child.Key})
	})
	if errors.Is(err, workflow.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !row.Parent.Answers(at) {
		return nil
	}
	_, err = s.e.write(ctx, "Cancel", func(ctx context.Context) ([]journal.Change, error) { return s.e.be.Cancel(ctx, row.ID) })
	if errors.Is(err, workflow.ErrRunEnded) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cancel child %s: %w", row.ID, err)
	}
	s.e.wake.notify()
	return nil
}
