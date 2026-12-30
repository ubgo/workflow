package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// startChunk is how many children one Create makes. Each such call has a lease of
// time (bounded), and the pass renews its lease between them: a store may hold the
// parent's row while it writes them, and a renewal waits for it. So a group of any
// size is started in one pass, and a pass that crashed goes on from the children
// that are there. It is 100, whatever a store itself puts into one transaction,
// since one Create has to end within a third of a lease on a slow store too: then a
// renewal that waited for it still comes in time.
const startChunk = 100

// starter starts the children of one pass's Call or Spawn as runs of their
// own, startChunk to a Create. The backend links each child to its parent's call in
// the write that creates it, and finds the children a call made again
// already started.
type starter struct {
	e      *Engine
	parent backend.RunRow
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
	var stopping string
	for part := range slices.Chunk(runs, startChunk) {
		if err := ctx.Err(); err != nil {
			return err
		}
		var cs []backend.Created
		if err := s.e.backend(ctx, "Create", func(ctx context.Context) (err error) { cs, err = s.e.be.Create(ctx, part...); return err }); err != nil {
			return err
		}
		s.e.noticeCreated(part, cs)
		s.e.wake.Notify()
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

// refuses reports whether an interceptor's error is its no to a child, which
// then never starts: a panic, a stopped pass and an interceptor that broke its
// contract (ErrMisuse) are not.
func refuses(ctx context.Context, err error) bool {
	return ctx.Err() == nil && !errors.Is(err, errPanicked) && !errors.Is(err, workflow.ErrMisuse)
}

// child is one child as the backend writes it.
func (s *starter) child(ctx context.Context, req journal.SpawnRequest, i int, it journal.SpawnItem) (backend.NewRun, error) {
	size := len(req.Items)
	if req.Call {
		size = 0
	}
	version := 0
	d, defined := req.Child.(workflow.Definition)
	if defined {
		version = d.Version() // 0 for a Ref defined without Version: the flow's current version
	}
	codec := s.e.opt.codec
	nr := backend.NewRun{ID: journal.NewRunID(), Flow: req.Child.Name(), Key: it.Key, Instance: journal.NewInstanceID(), LibraryKey: true,
		Codec: codec.Name(), Writer: req.Writer, KeyHash: req.KeyHash, Version: version, Dry: req.DryRun, Labels: maps.Clone(req.ParentTags),
		Queue: req.Queue, KeepDone: req.KeepDone, DropSignals: req.DropTaken,
		Parent: &journal.Parent{Run: req.Parent, Address: req.Address.String(), Identity: it.Identity, Index: i, Size: size,
			Each: req.Each, Counts: req.Counts, Detached: req.Detached}, ParentLease: req.Lease, MadeBy: req.Parent}
	if nr.KeyHash == "" {
		nr.KeyHash = hostkit.KeyHashScheme(codec)
	}
	if nr.Queue != "" && !s.e.Has(backend.CapQueue) {
		nr.Queue = "" // a child's queue is a placement hint a backend without queues runs anywhere
	}
	var err error
	if nr.InputFP, err = hostkit.Fingerprint(ctx, codec, nr.KeyHash, it.Input); err != nil {
		return backend.NewRun{}, err
	}
	if defined {
		if err := d.CheckInput(it.Input); err != nil { // a mismatch of code, no refusal: it counts only where the child would run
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
	info := journal.CodecInfo{Run: nr.ID, RunKey: it.Key, Flow: nr.Flow, Payload: journal.PayloadInput, Labels: nr.Labels}
	if nr.Input, err = hostkit.Seal(ctx, codec, info, it.Input); err != nil {
		return backend.NewRun{}, err
	}
	return nr, nil
}

// checkChild sets a child's limit keys. A full limit makes the child queue whatever SkipWhenFull says: a
// parent that starts a child wants it done (design 6.2.3).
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
func (s *starter) CancelChild(ctx context.Context, child journal.ChildRef, call journal.Address) error {
	var row backend.RunRow
	err := s.e.backend(ctx, "Get", func(ctx context.Context) (err error) {
		row, err = s.e.be.Get(ctx, workflow.RunRef{Flow: child.Flow, ID: child.ID, Key: child.Key})
		return err
	})
	if errors.Is(err, workflow.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !row.Parent.Answers(call) {
		return nil
	}
	_, err = s.e.write(ctx, "Cancel", func(ctx context.Context) ([]journal.Change, error) { return s.e.be.Cancel(ctx, row.ID) })
	if errors.Is(err, workflow.ErrRunEnded) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cancel child %s: %w", row.ID, err)
	}
	s.e.wake.Notify()
	return nil
}

// tooManyLeft says why a run does not end: its end, or its next generation,
// also stops the children still at work, in the same write, and that write took
// longer than the lease. The next pass tries the same again, so the line has
// what a person can do about it. Below startChunk such children it says nothing:
// they are not what took a lease.
func (e *Engine) tooManyLeft(ctx context.Context, run workflow.RunID, set journal.Settlement, err error) {
	vw, ok := e.be.(backend.Viewer)
	if !errors.Is(err, context.DeadlineExceeded) || !set.Status.Ended() && set.Continue == nil || !ok || !e.Has(backend.CapView) {
		return
	}
	var v journal.View
	children, live := 0, 0
	if err := e.backend(ctx, "View", func(ctx context.Context) (err error) {
		if v, err = vw.View(ctx, run); err != nil {
			return err
		}
		for _, l := range v.Children {
			if l.Detached {
				continue
			}
			children++
			if live == startChunk { // enough to know
				continue
			}
			row, err := e.be.Get(ctx, workflow.RunRef{ID: l.Run}) // the link stays when the child has ended
			switch {
			case errors.Is(err, workflow.ErrNotFound):
			case err != nil:
				return err
			case !row.Status.Ended():
				live++
			}
		}
		return nil
	}); err != nil || live < startChunk {
		return // the settle's own error is logged already
	}
	e.logf(slog.LevelWarn, "the run cannot end: its end also stops those of its children that are still at work, and that takes longer than the lease; cancel them first with Engine.CancelMatching, or use a longer Lease", "run", run, "flow", v.Flow, "children", children)
}
