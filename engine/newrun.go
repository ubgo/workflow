package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// newRun is a start as the backend writes it: the input sealed through the
// codec, its fingerprint and the run's ids; origin says whether the library
// made its key and whether it is a dry run's.
func (e *Engine) newRun(ctx context.Context, req workflow.StartRequest, origin seal.Origin, get getRun) (backend.NewRun, error) {
	if req.Flow == "" || len(req.Input) == 0 {
		return backend.NewRun{}, fmt.Errorf("%w: a start needs a flow and an input", workflow.ErrMisuse)
	}
	if err := e.reserved(req); err != nil {
		return backend.NewRun{}, err
	}
	if err := e.startStrands(req.Flow, req.Version); err != nil {
		return backend.NewRun{}, err
	}
	if d, ok := e.bodies.toCheck(req.Flow, req.Version); ok {
		if err := d.CheckInput(req.Input); err != nil {
			return backend.NewRun{}, err
		}
	}
	codec := e.opt.codec
	id := journal.RunID(origin.Run())
	if id == "" {
		id = journal.NewRunID()
	}
	nr := backend.NewRun{
		ID:           id,
		Flow:         req.Flow,
		Key:          req.Key,
		KeepKey:      req.KeepKey,
		Instance:     journal.NewInstanceID(),
		LibraryKey:   origin.FromLibrary(),
		MadeBy:       workflow.RunID(origin.MadeBy()),
		Writer:       req.Writer,
		Version:      req.Version,
		FlowDefaults: req.FlowDefaults,
		Dry:          origin.Dry(),
		Labels:       req.Labels,
		Source:       req.Source,
		DueAt:        req.At,
		Queue:        req.Queue,
		Priority:     req.Priority,
		Codec:        codec.Name(),
		KeyHash:      hostkit.KeyHashScheme(codec),
	}
	scheme, err := schemeFor(ctx, get, req.Flow, req.Key, nr.KeyHash)
	if err != nil {
		return backend.NewRun{}, err
	}
	if nr.InputFP, err = hostkit.Fingerprint(ctx, codec, scheme, req.Input); err != nil {
		return backend.NewRun{}, err
	}
	info := journal.CodecInfo{Run: nr.ID, RunKey: req.Key, Flow: req.Flow, Payload: journal.PayloadInput, Labels: req.Labels}
	if nr.Input, err = hostkit.Seal(ctx, codec, info, req.Input); err != nil {
		return backend.NewRun{}, err
	}
	if req.Signal != nil {
		def, _ := e.bodies.toCheck(req.Flow, req.Version)
		rec, err := e.signalRecord(ctx, def, journal.CodecInfo{Run: nr.ID, RunKey: req.Key, Flow: req.Flow, Labels: req.Labels}, *req.Signal)
		if err != nil {
			return backend.NewRun{}, err
		}
		nr.Signal = &rec
	}
	return nr, nil
}

// schemeFor is the hash scheme an input is compared under: the scheme of the
// run its key names, else this host's.
func schemeFor(ctx context.Context, get getRun, flow, key, own string) (string, error) {
	if key == "" {
		return own, nil
	}
	row, err := get(ctx, workflow.RunRef{Flow: flow, Key: key})
	switch {
	case errors.Is(err, workflow.ErrNotFound):
		return own, nil
	case err != nil:
		return "", err
	case row.InputFP != "":
		return hostkit.SchemeOf(row.InputFP), nil
	}
	return own, nil
}
