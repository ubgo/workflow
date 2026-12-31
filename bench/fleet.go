//go:build !v02

package main

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
)

// newEngine is the engine every measured worker runs: the defaults (poll 1 s,
// lease 30 s) and a node name.
func (w *wfStore) newEngine(opts ...engine.Option) *engine.Engine {
	return newEngine(w.store.Backend(), opts...)
}

func newEngine(be backend.Backend, opts ...engine.Option) *engine.Engine {
	base := []engine.Option{engine.Node("bench")}
	if engineLog != nil {
		base = append(base, engine.Logger(slog.New(slog.NewJSONHandler(engineLog, nil))))
	}
	return engine.New(be, append(base, opts...)...)
}

// worker runs a worker of slots slots serving flows until stop is called.
type worker struct {
	cancel context.CancelFunc
	done   chan error
}

// fleet is several workers on one database, each with an engine, a store and
// a pool of its own, as separate processes have; here they share this
// process, so a job can see what every other worker's jobs do.
type fleet struct {
	engs    []*engine.Engine
	backs   []*timed
	workers []*worker
}

// startFleet starts n workers of slots slots each. Those it started have
// stopped when it fails.
func (w *wfStore) startFleet(ctx context.Context, n, slots int, opts []engine.Option, flows ...workflow.Definition) (*fleet, error) {
	f := &fleet{}
	for i := range n {
		s := w.store
		if i > 0 {
			var err error
			if s, err = w.connect(); err != nil {
				return nil, errors.Join(err, f.stop())
			}
			w.more = append(w.more, s)
		}
		b := &timed{Backend: s.Backend()}
		eng := newEngine(b, append([]engine.Option{engine.Node("bench" + strconv.Itoa(i))}, opts...)...)
		wk, err := startWorker(ctx, eng, slots, flows...)
		if err != nil {
			return nil, errors.Join(err, f.stop())
		}
		f.engs = append(f.engs, eng)
		f.backs = append(f.backs, b)
		f.workers = append(f.workers, wk)
	}
	return f, nil
}

func (f *fleet) stop() error {
	for _, w := range f.workers { // all at once: one that still runs would take what the others gave back
		w.cancel()
	}
	var err error
	for _, w := range f.workers {
		err = errors.Join(err, w.stop())
	}
	return err
}

func startWorker(ctx context.Context, eng *engine.Engine, slots int, flows ...workflow.Definition) (*worker, error) {
	w := eng.Worker(engine.Slots(slots))
	if err := w.Register(flows...); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	wk := &worker{cancel: cancel, done: make(chan error, 1)}
	go func() { wk.done <- w.Start(ctx) }()
	return wk, nil
}

func (w *worker) stop() error {
	w.cancel()
	select {
	case err := <-w.done:
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	case <-time.After(2 * time.Minute):
		return errors.New("the worker did not stop within 2 minutes")
	}
}

// engineStartOnly is a producer engine's options: it starts runs and never
// works them.
func engineStartOnly() []engine.Option { return []engine.Option{engine.StartOnly()} }
