package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// starter starts the children of one pass's Call or Spawn as runs of their
// own, in one Create. The backend links each child to its parent's call in
// the write that creates it, and finds the children a call made again
// already started.
type starter struct {
	e      *Engine
	parent RunRow
}

// StartChildren implements journal.Starter.
func (s *starter) StartChildren(ctx context.Context, req journal.SpawnRequest) error {
	if len(req.Items) == 0 { // an empty group is done at once
		now, err := s.e.now(ctx)
		if err != nil {
			return err
		}
		rec := journal.Record{ID: req.Address.GroupSignal(), Output: []byte(`{"Children":[]}`), DeliveryID: req.Address.DoneDelivery(), At: now}
		return s.e.backend(ctx, "Deliver", func(ctx context.Context) error { return s.e.be.Deliver(ctx, req.Parent, rec) })
	}
	runs := make([]NewRun, 0, len(req.Items))
	for i, it := range req.Items {
		nr, err := s.child(ctx, req, i, it)
		if err != nil {
			return err
		}
		runs = append(runs, nr)
	}
	var cs []Created
	if err := s.e.backend(ctx, "Create", func(ctx context.Context) error {
		var err error
		cs, err = s.e.be.Create(ctx, runs...)
		return err
	}); err != nil {
		return err
	}
	s.e.noticeCreated(runs, cs)
	s.e.wake.Notify()
	return nil
}

// child is one child as the backend writes it.
func (s *starter) child(ctx context.Context, req journal.SpawnRequest, i int, it journal.SpawnItem) (NewRun, error) {
	size := len(req.Items)
	if req.Call {
		size = 0
	}
	version := 0
	if d, ok := req.Child.(workflow.Definition); ok {
		version = d.Version() // 0 for a Ref defined without Version: the flow's current version
		if err := d.CheckInput(it.Input); err != nil {
			return NewRun{}, err
		}
	}
	codec := s.e.opt.codec
	nr := NewRun{ID: journal.NewRunID(), Flow: req.Child.Name(), Key: it.Key, Instance: journal.NewInstanceID(), LibraryKey: true,
		Codec: codec.Name(), Writer: req.Writer, KeyHash: req.KeyHash, Version: version, Dry: req.DryRun, Labels: maps.Clone(req.ParentTags),
		Queue: req.Queue, KeepDone: req.KeepDone, KeepCompensated: it.KeepCompensated, DropSignals: req.DropTaken,
		Parent: &journal.Parent{Run: req.Parent, Address: req.Address.String(), Identity: it.Identity, Index: i, Size: size,
			Each: req.Each, Counts: req.Counts, Detached: req.Detached}}
	if nr.KeyHash == "" {
		nr.KeyHash = hostkit.KeyHashScheme(codec)
	}
	if nr.Queue != "" && !s.e.Has(CapQueue) {
		nr.Queue = "" // a child's queue is a placement hint a backend without queues runs anywhere
	}
	var err error
	if nr.InputFP, err = hostkit.Fingerprint(ctx, codec, nr.KeyHash, it.Input); err != nil {
		return NewRun{}, err
	}
	if d, ok := req.Child.(workflow.Definition); ok {
		keys, err := limitKeysOf(d, it.Input)
		if err != nil {
			return NewRun{}, err
		}
		if len(keys) > 0 && !s.e.Has(CapLimits) {
			return NewRun{}, unsupported(CapLimits)
		}
		nr.Limits = keys
	}
	if err := s.e.interceptChild(ctx, &nr, it.Input, workflow.RunRef{Flow: s.parent.Flow, ID: req.Parent}); err != nil {
		return NewRun{}, err
	}
	// sealed last: a codec may pick its key by the labels the interceptors settled
	info := journal.CodecInfo{Run: nr.ID, RunKey: it.Key, Flow: nr.Flow, Payload: journal.PayloadInput, Labels: nr.Labels}
	if nr.Input, err = hostkit.Seal(ctx, codec, info, it.Input); err != nil {
		return NewRun{}, err
	}
	return nr, nil
}

// CancelChild implements journal.Starter: a Call's timeout asks its child to
// stop. A child that is gone or ended has nothing to stop.
func (s *starter) CancelChild(ctx context.Context, child journal.ChildRef) error {
	var row RunRow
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
	err = s.e.backend(ctx, "Cancel", func(ctx context.Context) error { _, err := s.e.be.Cancel(ctx, row.ID); return err })
	if errors.Is(err, workflow.ErrRunEnded) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cancel child %s: %w", row.ID, err)
	}
	s.e.wake.Notify()
	return nil
}
