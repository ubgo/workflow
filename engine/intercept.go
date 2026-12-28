package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/seal"
)

// errStartPanicked is what a second entry of next gets when the first one
// panicked.
var errStartPanicked = errors.New("engine: the start panicked")

// InterceptStart wraps every Start, Call and Spawn of the engine with
// interceptors, the first outermost (design 6.4): each may refuse, add
// labels or a source, or pass the request on.
func InterceptStart(fns ...workflow.StartInterceptor) Option {
	return optionFunc(func(o *options) { o.startIntercept = append(o.startIntercept, fns...) })
}

// originOf is who built a direct start: the library only when ctx carries
// its mark for this very flow, key and input (a start made inside a call);
// any Origin the request carries is a copy anyone can make, and is ignored.
func originOf(ctx context.Context, req workflow.StartRequest) seal.Origin {
	return seal.TakeStart(ctx, req.Flow, req.Key, req.Input)
}

// intercepted runs req through the start interceptors, then last. The host
// alone sets the start's Origin: the interceptors read it, and what reaches
// last carries origin again, or none when an interceptor changed the flow,
// key or input, so no interceptor can lend one start's origin to another.
// last is entered once: an interceptor that calls next again gets the first
// entry's ref and error back, so a re-entry never creates a second run (the
// first may have been written even when it reported an error).
func (e *Engine) intercepted(ctx context.Context, req workflow.StartRequest, origin seal.Origin, last func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
	var (
		once sync.Once // an interceptor may call next from two goroutines
		ref  workflow.RunRef
		err  error
	)
	req.Origin = origin
	flow, key, input := req.Flow, req.Key, bytes.Clone(req.Input)
	next := func(ctx context.Context, r workflow.StartRequest) (workflow.RunRef, error) {
		r.Origin = origin
		if r.Flow != flow || r.Key != key || !bytes.Equal(r.Input, input) {
			r.Origin = seal.Origin{} // another start than the one the origin was taken for
		}
		once.Do(func() {
			err = errStartPanicked // stays when last panics: a re-entry never reads a success
			ref, err = last(ctx, r)
		})
		return ref, err
	}
	for i := len(e.opt.startIntercept) - 1; i >= 0; i-- {
		f, inner := e.opt.startIntercept[i], next
		next = func(ctx context.Context, r workflow.StartRequest) (workflow.RunRef, error) { return f(ctx, r, inner) }
	}
	return next(ctx, req)
}

// interceptChild passes one child start through the interceptors. The child
// is created with its group, in one write, so an interceptor sees it as a
// start whose ref is already known; what it may change is the child's
// labels, source, queue and priority. A refusal fails the call that starts
// it.
func (e *Engine) interceptChild(ctx context.Context, nr *NewRun, input []byte, parent workflow.RunRef) error {
	if len(e.opt.startIntercept) == 0 {
		return nil
	}
	req := workflow.StartRequest{Flow: nr.Flow, Version: nr.Version, Input: input, Writer: nr.Writer, Key: nr.Key,
		Queue: nr.Queue, Priority: nr.Priority, Labels: nr.Labels, Source: nr.Source, Parent: parent, Limits: nr.Limits,
		Origin: seal.Library(nr.Dry)} // the library starts a child: a guard on outside starts lets it through
	passed := false
	// a panic is the start's error: the pass gives the run back (6.4)
	err := guard("StartInterceptor", func() error {
		// the library made the child key (design 4.2), so a source guard lets it pass
		_, err := e.intercepted(ctx, req, seal.Library(nr.Dry), func(_ context.Context, r workflow.StartRequest) (workflow.RunRef, error) {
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
