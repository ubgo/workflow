package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/seal"
)

// errStartPanicked is what a second entry of next gets when the first one
// panicked.
var errStartPanicked = errors.New("engine: the start panicked")

// InterceptStart adds functions that see every start before it is made: Start of
// a flow, Call and Spawn, and the ticks of schedules. Use them for rules that
// hold for all starts: refuse some, or add labels or a source. The first one is
// the outermost. An error it returns refuses the start: a child that is refused
// fails the call that asked for it, and a tick starts nothing. It must call next
// to go ahead, and next creates the run once however often it is called. For a
// child or a tick it can change only labels, source, queue and priority.
func InterceptStart(fns ...workflow.StartInterceptor) Option {
	return optionFunc(func(o *options) { o.startIntercept = append(o.startIntercept, fns...) })
}

// originOf is who built a direct start: the library only when ctx carries
// its mark for this very flow, key and input (a start made inside a call).
// It is taken once, at entry.
func originOf(ctx context.Context, req workflow.StartRequest) seal.Origin {
	return seal.TakeStart(ctx, req.Flow, req.Key, req.Input).As(seal.TakeRun(ctx))
}

// intercepted runs req through the start interceptors, then last. origin is
// the one the host took at entry: each interceptor reads it through
// workflow.StartOrigin, from a ctx the chain sets again at every layer, and
// last is handed it from here, never from a ctx or a request, so nothing an
// interceptor saves, wraps or rebuilds changes who the host says built the
// start. last is entered once: an interceptor that calls next again gets the
// first entry's ref and error back, so a re-entry never creates a second run
// (the first may have been written even when it reported an error).
func (e *Engine) intercepted(ctx context.Context, req workflow.StartRequest, origin seal.Origin, last func(context.Context, workflow.StartRequest, seal.Origin) (workflow.RunRef, error)) (workflow.RunRef, error) {
	var (
		once sync.Once // an interceptor may call next from two goroutines
		ref  workflow.RunRef
		err  error
	)
	next := func(ctx context.Context, r workflow.StartRequest) (workflow.RunRef, error) {
		once.Do(func() {
			err = errStartPanicked // stays when last panics: a re-entry never reads a success
			ref, err = last(ctx, r, origin)
		})
		return ref, err
	}
	for i := len(e.opt.startIntercept) - 1; i >= 0; i-- {
		f, inner := e.opt.startIntercept[i], next
		next = func(ctx context.Context, r workflow.StartRequest) (workflow.RunRef, error) {
			return f(seal.WithOrigin(ctx, origin), r, inner)
		}
	}
	return next(ctx, req)
}

// interceptChild passes one child start through the interceptors. The child
// is created with its group, in one write, so an interceptor sees it as a
// start whose ref is already known; what it may change is the child's
// labels, source, queue and priority. A refusal fails the call that starts
// it.
func (e *Engine) interceptChild(ctx context.Context, nr *backend.NewRun, input []byte, parent workflow.RunRef) error {
	if len(e.opt.startIntercept) == 0 {
		return nil
	}
	req := workflow.StartRequest{
		Flow:         nr.Flow,
		Version:      nr.Version,
		Input:        input,
		Writer:       nr.Writer,
		Key:          nr.Key,
		Queue:        nr.Queue,
		FlowDefaults: nr.FlowDefaults,
		Priority:     nr.Priority,
		Labels:       nr.Labels,
		Source:       nr.Source,
		Parent:       parent,
		Limits:       nr.Limits,
	}
	passed := false
	// a panic is the start's error: the pass gives the run back
	err := guard("StartInterceptor", func() error {
		// the library made the child key, so a source guard lets it pass
		_, err := e.intercepted(ctx, req, seal.Library(nr.Dry), func(_ context.Context, r workflow.StartRequest, _ seal.Origin) (workflow.RunRef, error) {
			if err := e.reserved(r); err != nil {
				return workflow.RunRef{}, err
			}
			passed = true
			nr.Labels, nr.Source, nr.Queue, nr.Priority = r.Labels, r.Source, r.Queue, r.Priority
			return workflow.RunRef{Flow: nr.Flow, ID: nr.ID}, nil
		})
		return err
	})
	if err == nil && !passed {
		err = fmt.Errorf("%w: a StartInterceptor returned without calling next for a child of %s", workflow.ErrMisuse, parent.ID)
	}
	return err
}
