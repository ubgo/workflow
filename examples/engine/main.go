// Command engine watches one order on an engine, from its start to its end,
// and brings it on after its mail failed. It is the code of
// docs/layers/engine.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// service is a bank or a mail server. It answers with the errors it was given,
// one for each try, and works after that.
type service struct {
	name  string
	fails []error
}

func (s *service) Name() string { return s.name }

// Keyed implements workflow.Keyed.
func (s *service) Keyed() bool { return true }

// Run implements workflow.Action.
func (s *service) Run(ctx context.Context, order string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New(s.name + ": called outside a flow, so there is no key")
	}
	return s.request(key, order)
}

// request stands for the request, whose key a real service remembers.
func (s *service) request(_, order string) (string, error) {
	if len(s.fails) > 0 {
		err := s.fails[0]
		s.fails = s.fails[1:]
		return "", err
	}
	return s.name + " did " + order, nil
}

var (
	bank = &service{name: "bank.charge"}
	mail = &service{name: "mail.send"}
)

var packed = workflow.NewSignal[string]("packed")

// snippet:flow
// fulfil takes the money, waits until the lamp is packed, and writes a mail.
var fulfil = workflow.Define("order.fulfil", func(ctx workflow.Ctx, order string) (string, error) {
	twice := workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Minute})
	if _, err := workflow.Do(ctx, "charge", bank, order, twice); err != nil {
		return "", err
	}
	if _, err := workflow.Wait(ctx, "packed", packed); err != nil {
		return "", err
	}
	return workflow.Do(ctx, "mail", mail, order)
}, workflow.Accepts(packed))

// snippet:end

// snippet:watch
// watch prints what the engine does. It is told after each thing was saved.
func watch(w io.Writer) workflow.Observer {
	return func(o workflow.Observed) {
		switch {
		case o.Record.Key != "":
			fmt.Fprintf(w, "    %s is %s\n", o.Record.Key, o.Record.Status)
		case o.Status == workflow.StatusRunning:
			fmt.Fprintln(w, "  pass begins")
		case o.Left != "":
			fmt.Fprintf(w, "  pass ends, the run is %s\n", o.Status)
		}
	}
}

// snippet:end

func run(ctx context.Context, w io.Writer) error {
	bank.fails = []error{errors.New("the bank is busy")}
	mail.fails = []error{errors.New("the mail server is down")}
	clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(clk))
	// snippet:engine
	eng := engine.New(be,
		engine.Clock(clk), // for this example only: a clock moved by hand
		engine.Observe(watch(w)),
		engine.Lease(time.Minute),
		engine.Retention(30*24*time.Hour),
	)
	worker := eng.Worker(engine.Slots(4), engine.Needs(backend.CapPrune))
	if err := worker.Register(fulfil); err != nil {
		return err
	}
	// snippet:end
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)

	fmt.Fprintln(w, "alice orders a lamp")
	order, err := fulfil.Start(ctx, eng, "order 7", workflow.Key("order-7"))
	if err != nil {
		return err
	}
	ended := make(chan struct{})
	go func() { defer close(ended); stop(worker.Start(ctx)) }()
	defer func() { stop(nil); <-ended }()
	if err := eng.Idle(ctx); err != nil {
		return err
	}
	fmt.Fprintln(w, "a minute later")
	clk.Advance(time.Minute)
	if err := eng.Idle(ctx); err != nil {
		return err
	}
	fmt.Fprintln(w, "maria packed the lamp")
	if err := workflow.Send(ctx, eng, order.Ref(), packed, "maria"); err != nil {
		return err
	}
	if err := eng.Idle(ctx); err != nil {
		return err
	}
	fmt.Fprintln(w, "bob repairs the mail server and looks for failed runs")
	if err := repair(ctx, w, eng); err != nil {
		return err
	}
	_, err = order.Result(ctx)
	return errors.Join(err, eng.Idle(ctx))
}

func repair(ctx context.Context, w io.Writer, eng *engine.Engine) error {
	// snippet:repair
	page, err := eng.Query(ctx, backend.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusFailed}, Limit: 50})
	if damaged := (*backend.DamagedError)(nil); errors.As(err, &damaged) {
		fmt.Fprintln(w, "cannot read:", damaged.Names) // the page has the others
	} else if err != nil {
		return err
	}
	left := 0
	for _, row := range page.Runs {
		run := workflow.RunRef{ID: row.ID}
		points, err := history.ResetPoints(ctx, eng.Backend(), run)
		if err == nil && (len(points) == 0 || points[0].IsGuess) {
			// The flow's own code failed, or somebody went on with the run since we read it.
			fmt.Fprintf(w, "%s is left alone: no call of it is known to have failed\n", row.Key)
			left++
			continue
		}
		var from journal.ResetRequest
		var plan journal.ResetPlan
		if err == nil {
			from = journal.ResetRequest{From: points[0].From, KeepDone: points[0].KeepDone} // the best one
			plan, err = eng.PlanReset(ctx, run, from)
		}
		if err == nil && needsAPerson(plan) {
			fmt.Fprintf(w, "%s is left alone: look at its plan\n", row.Key)
			left++
			continue
		}
		if err == nil {
			fmt.Fprintf(w, "%s failed at %s: %s\n", row.Key, from.From, row.Err.Msg)
			fmt.Fprintf(w, "a reset keeps %v and makes %d call again\n", plan.Kept, len(plan.Again))
			// Only if nobody touched the run since we read it.
			seen := engine.RunAt{Attempt: row.Attempt, Generation: row.Generation}
			err = eng.ResetAt(ctx, run, from, seen)
		}
		if leaveAlone(err) {
			fmt.Fprintf(w, "%s is left alone: %v\n", row.Key, err)
			left++
			continue // the runs after it still need their repair
		}
		if err != nil {
			return err
		}
	}
	if left > 0 {
		fmt.Fprintf(w, "%d of %d failed runs are left alone\n", left, len(page.Runs))
	}
	// snippet:end
	return nil
}

// snippet:person
// needsAPerson says that a reset may do something twice, or that the plan has more to
// say than which calls run again.
func needsAPerson(p journal.ResetPlan) bool {
	noKey := func(c journal.PlannedCall) bool { return c.NoKey }
	return slices.ContainsFunc(p.Again, noKey) || len(p.Unknown) > 0 || len(p.Notes) > 0
}

// snippet:end

// snippet:alone
// leaveAlone says that err is about this one run: somebody reset it, continued it,
// cancelled it or deleted it since we read it.
func leaveAlone(err error) bool {
	return slices.ContainsFunc([]error{
		engine.ErrMovedOn, journal.ErrLeaseLost, workflow.ErrRunEnded,
		workflow.ErrNotFound, workflow.ErrExists,
		// The plan's answer for a run that somebody reset to its start: it has no calls
		// yet. Also for a child whose parent went on without it.
		workflow.ErrMisuse,
	}, func(target error) bool { return errors.Is(err, target) })
}

// snippet:end

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
