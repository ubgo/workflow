// Package guard checks starts before a host takes them.
package guard

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/ubgo/workflow"
)

// ErrSource is a start refused for its source. It also matches
// workflow.ErrMisuse: the code that starts the run is wrong.
var ErrSource = errors.New("guard: start refused for its source")

// RequireSource refuses a start whose StartRequest.Source is empty, so no
// run lands in a runs view without saying who started it. With allowed
// sources given, the source must also be one of them, so a typo ("webook")
// is refused where the run is started instead of making a filter value
// nobody looks for. A start the library makes (a child run, or a start made
// inside a call with no Key, whose key the library derives) passes: its
// source is not the caller's to set. A start inside a call with its own Key
// is the caller's, and is checked.
//
// An empty allowed source refuses every start, so a bad allow-list fails on
// the first start rather than never matching.
func RequireSource(allowed ...string) workflow.StartInterceptor {
	var bad error
	if slices.Contains(allowed, "") {
		bad = fmt.Errorf("%w: %w: guard.RequireSource: an allowed source is empty", ErrSource, workflow.ErrMisuse)
	}
	allowed = slices.Clone(allowed)
	return func(ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		switch {
		case bad != nil:
			return workflow.RunRef{}, bad
		case req.Origin.FromLibrary():
			return next(ctx, req)
		case req.Source == "":
			return workflow.RunRef{}, fmt.Errorf("%w: %w: a start of %q has no source", ErrSource, workflow.ErrMisuse, req.Flow)
		case len(allowed) > 0 && !slices.Contains(allowed, req.Source):
			return workflow.RunRef{}, fmt.Errorf("%w: %w: a start of %q has source %q, not one of %q", ErrSource, workflow.ErrMisuse, req.Flow, req.Source, allowed)
		}
		return next(ctx, req)
	}
}
