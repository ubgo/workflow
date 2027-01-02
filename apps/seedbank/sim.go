package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
)

// sim runs an App on a clock that jumps, for the demo and the tests. It plays the people in
// the cold room too.
type sim struct {
	*App
	clk     *clock.Fake
	workers []*engine.Worker
	stop    context.CancelFunc
	ended   chan error
	visits  []string // the runs of the visits to the cold room, in order
}

func newSim(ctx context.Context, cfg Config, clk *clock.Fake) (*sim, error) {
	cfg.Clock = clk
	a, err := openApp(ctx, cfg)
	if err != nil {
		return nil, err
	}
	s := &sim{App: a, clk: clk}
	if s.workers, err = a.workers(); err != nil {
		return nil, errors.Join(err, a.close())
	}
	ctx, s.stop = context.WithCancel(ctx)
	s.ended = make(chan error, len(s.workers))
	for _, w := range s.workers {
		go func() { s.ended <- w.Start(ctx) }()
	}
	return s, nil
}

// close stops the workers as a deploy does, and closes the files.
func (s *sim) close(ctx context.Context) error {
	var errs []error
	for _, w := range s.workers {
		errs = append(errs, w.Drain(ctx))
	}
	for range s.workers {
		errs = append(errs, <-s.ended)
	}
	s.stop()
	return errors.Join(append(errs, s.App.close())...)
}

// settle lets everything that is due now happen, and lets each person leave the cold room.
func (s *sim) settle(ctx context.Context) error {
	for {
		if err := s.eng.Idle(ctx); err != nil {
			return err
		}
		in, err := s.inTheRoom(ctx)
		if err != nil {
			return err
		}
		if len(in) > 1 {
			return fmt.Errorf("%d people are in the cold room", len(in))
		}
		if len(in) == 0 {
			return nil
		}
		s.visits = append(s.visits, string(in[0].ID))
		if err := workflow.Send(ctx, s.eng, in[0], leftRoom, "out", workflow.DeliveryID("out")); err != nil {
			return err
		}
	}
}

// run lets the time pass from one due moment to the next, and ends at the given time.
func (s *sim) run(ctx context.Context, until time.Time) error {
	for {
		if err := s.settle(ctx); err != nil {
			return err
		}
		next, err := s.nextDue(ctx)
		if err != nil {
			return err
		}
		if next.IsZero() || next.After(until) {
			s.clk.Set(until)
			return s.settle(ctx)
		}
		s.clk.Set(next)
		if !next.After(s.clk.Now()) { // due already, and waiting for the worker's next poll
			s.clk.Advance(time.Second)
		}
	}
}

func (s *sim) pass(ctx context.Context, d time.Duration) error { return s.run(ctx, s.clk.Now().Add(d)) }

// nextDue is the earliest time at which a run or a schedule is due.
func (s *sim) nextDue(ctx context.Context) (next time.Time, err error) {
	earlier := func(t time.Time) {
		if !t.IsZero() && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	runs, err := s.runsOf(ctx, "", nil, workflow.StatusWaiting, workflow.StatusQueued)
	if err != nil {
		return next, err
	}
	for _, r := range runs {
		earlier(r.DueAt)
	}
	plans, err := s.eng.Schedules(ctx)
	if err != nil {
		return next, err
	}
	for _, p := range plans {
		if !p.Paused {
			earlier(p.Next)
		}
	}
	return next, nil
}
