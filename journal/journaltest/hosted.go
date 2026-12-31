package journaltest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// Hosted has FlowSuite run its flows on a host with workers, in place of
// RunInline.
type Hosted struct {
	// New returns an empty store whose own clock is c, as a worker needs it.
	New func(t *testing.T, c *clock.Fake) journal.InlineStore
	// Host is the host over a store that New or Harness.Reopen returned: the
	// suite sends, cancels, resets and resumes through it. It runs nothing.
	Host func(s journal.InlineStore, c *clock.Fake) Operated
	// Work has workers run one run until it stops, or until nothing here can
	// move it, and has stopped them when it returns. Its error is a refusal of
	// the start, the reset or the resume, or the cause of a ctx that ended.
	Work func(ctx context.Context, w Work) error
	// Skip names the cases that cannot run through a worker, each with the reason.
	// A name that is no case fails the suite, so a skip does not outlive a case
	// that was renamed.
	Skip map[string]string
}

// Operated is a host an operator can act on.
type Operated interface {
	workflow.Host
	// Reset runs the run again from a call, as journal.Store.Reset does. A refusal
	// is ErrMisuse, ErrNotResettable or a *journal.ForwardError.
	Reset(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest) error
	// Resume lets a failed or changed run go on as it stands, as journal.Store.Resume
	// does.
	Resume(ctx context.Context, ref workflow.RunRef) error
}

// Work is what RunInline is asked, for a host with workers.
type Work struct {
	Store journal.InlineStore // where the run is saved
	Clock *clock.Fake         // the only time there is
	Run   workflow.RunID      // the run to start, or to go on with
	Flow  workflow.Definition // the flow the worker registers
	// Start starts the run on the host the workers belong to. Called for a run that
	// is there, with its key, it answers ErrExists, or ErrKeyConflict when the case
	// changed the input.
	Start func(ctx context.Context, h workflow.Host, opts ...workflow.StartOption) error
	Still bool // time stands still: a run that sleeps parks
	// Waits, when set, is called each time only time can move the run on, with
	// that saved, and Work goes on waiting for the clock.
	Waits func()
	// ResetFrom is the call to reset the run from first (workflow.ResetFrom); "":
	// none.
	ResetFrom string
	Codes     *workflow.ErrorCodes // of workflow.Codes; nil: the built-in ones alone
}

// hostOption is an option of RunInline that says what it is on a host.
type hostOption struct {
	workflow.InlineOption
	set func(*Work)
}

func resetFrom(key string) workflow.InlineOption {
	return hostOption{workflow.ResetFrom(key), func(w *Work) { w.ResetFrom = key }}
}

func withErrors(c *workflow.ErrorCodes) workflow.InlineOption {
	return hostOption{workflow.WithErrors(c), func(w *Work) { w.Codes = c }}
}

// host is the host the case's sends, cancels and resets go through, or nil.
func (s *suite) host() Operated {
	if s.h.Hosted == nil {
		return nil
	}
	return s.h.Hosted.Host(s.store, s.clock)
}

// hosted is inline on a host with workers.
func hosted[In, Out any](ctx context.Context, s *suite, fl workflow.Flow[In, Out], run string, in In, opts []workflow.InlineOption) (Out, error) {
	s.Helper()
	var zero Out
	w := Work{Store: s.store, Clock: s.clock, Run: workflow.RunID(run), Flow: fl,
		Start: func(ctx context.Context, h workflow.Host, opts ...workflow.StartOption) error {
			_, err := fl.Start(ctx, h, in, opts...)
			return err
		}}
	for _, o := range opts {
		h, ok := o.(hostOption)
		if !ok {
			s.Fatalf("an option of RunInline that no host has (%T): the case is one for Hosted.Skip", o)
		}
		h.set(&w)
	}
	if err := s.h.Hosted.Work(ctx, w); err != nil {
		return zero, err
	}
	h := fl.Attach(s.host(), workflow.RunRef{ID: w.Run})
	info, err := h.Info(ctx)
	if err != nil {
		return zero, err
	}
	if !info.Status.Stopped() {
		return zero, &workflow.RunError{Ref: info.Ref, Status: workflow.StatusWaiting, Err: fmt.Errorf("%w for %s", workflow.ErrWaiting, info.WaitingFor)}
	}
	return h.Result(ctx)
}

// newSuite is one case's setting, or why it does not run.
func (h Harness) newSuite(t *testing.T, name string) *suite {
	c := clock.NewFake(epoch)
	s := &suite{T: t, h: h, clock: c, world: newProvider()}
	if h.Hosted == nil {
		s.store = h.New(t)
		return s
	}
	if why, ok := h.Hosted.Skip[name]; ok {
		t.Skip(why)
	}
	s.store = h.Hosted.New(t, c)
	return s
}

// inlineUntil runs a flow until ctx ends, a minute at most.
func inlineUntil[In, Out any](ctx context.Context, s *suite, fl workflow.Flow[In, Out], run string, in In, opts ...workflow.InlineOption) (Out, error) {
	s.Helper()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	defer time.AfterFunc(time.Minute, stop).Stop() // a wrong store may offer one signal for ever
	if s.h.Hosted != nil {
		return hosted(ctx, s, fl, run, in, opts)
	}
	return workflow.RunInline(ctx, fl, in, s.options(run, opts)...)
}
