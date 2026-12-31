// Command run-states brings one run into each state a run can be in, and
// tries on it what a person or a program can do to a run. It is the code of
// docs/reference/run-states.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var goAhead = workflow.NewSignal[string]("go")

// step is a call that does what the input says.
func step(ctx workflow.Ctx, in string, hold <-chan struct{}) error {
	_, err := workflow.Run(ctx, "work", func(ctx context.Context) (string, error) {
		switch in {
		case "fail":
			return "", errors.New("the printer is on fire")
		case "hang":
			select {
			case <-hold:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return "", nil
	})
	return err
}

// flow is the flow of every run here. With changed, its code makes a call
// that no run started before has.
func flow(changed bool, hold <-chan struct{}) workflow.Flow[string, string] {
	return workflow.Define("print", func(ctx workflow.Ctx, in string) (string, error) {
		if changed {
			if err := workflow.Event(ctx, "new", "this line is new"); err != nil {
				return "", err
			}
		}
		if err := step(ctx, in, hold); err != nil {
			return "", err
		}
		if in == "wait" {
			return workflow.Wait(ctx, "go", goAhead)
		}
		return "printed", nil
	}, workflow.Accepts(goAhead))
}

// shop is one engine with one worker.
type shop struct {
	eng  *engine.Engine
	stop func()
}

func open(ctx context.Context, be backend.Backend, fl workflow.Flow[string, string]) (shop, error) {
	eng := engine.New(be, engine.Logger(nil))
	worker := eng.Worker()
	if err := worker.Register(fl); err != nil {
		return shop{}, err
	}
	ctx, cancel := context.WithCancel(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); _ = worker.Start(ctx) }()
	return shop{eng: eng, stop: func() { cancel(); <-ended }}, nil
}

// into starts a run and brings it into a state.
func into(ctx context.Context, state workflow.RunStatus) (s shop, ref workflow.RunRef, err error) {
	be, hold := memory.New(), make(chan struct{})
	fl := flow(false, hold)
	if s, err = open(ctx, be, fl); err != nil {
		return s, ref, err
	}
	var opts []workflow.StartOption
	in := map[workflow.RunStatus]string{
		workflow.StatusRunning: "hang",
		workflow.StatusWaiting: "wait",
		workflow.StatusChanged: "wait",
		workflow.StatusFailed:  "fail",
	}[state]
	if state == workflow.StatusQueued || state == workflow.StatusCancelled {
		opts = append(opts, workflow.At(time.Now().Add(time.Hour)))
	}
	run, err := fl.Start(ctx, s.eng, in, opts...)
	if err != nil {
		return s, ref, err
	}
	switch state {
	case workflow.StatusRunning:
		for {
			info, err := run.Info(ctx)
			if err != nil || info.Records > 0 {
				return s, run.Ref(), err
			}
			time.Sleep(time.Millisecond)
		}
	case workflow.StatusCancelled:
		err = run.Cancel(ctx)
	case workflow.StatusChanged: // the shop closes, and opens again with other code
		if err := s.eng.Idle(ctx); err != nil {
			return s, ref, err
		}
		s.stop()
		if s, err = open(ctx, be, flow(true, hold)); err == nil {
			err = workflow.Send(ctx, s.eng, run.Ref(), goAhead, "now")
		}
	}
	return s, run.Ref(), errors.Join(err, s.eng.Idle(ctx))
}

// tried are the things to do to a run.
var tried = []struct {
	name string
	do   func(ctx context.Context, eng *engine.Engine, ref workflow.RunRef) error
}{
	{"send", func(ctx context.Context, eng *engine.Engine, ref workflow.RunRef) error {
		return workflow.Send(ctx, eng, ref, goAhead, "now")
	}},
	{"cancel", func(ctx context.Context, eng *engine.Engine, ref workflow.RunRef) error { return eng.Cancel(ctx, ref) }},
	{"resume", func(ctx context.Context, eng *engine.Engine, ref workflow.RunRef) error { return eng.Resume(ctx, ref) }},
	{"reset", func(ctx context.Context, eng *engine.Engine, ref workflow.RunRef) error {
		from := journal.FromStart
		if info, err := eng.Info(ctx, ref); err != nil {
			return err
		} else if info.Records == 0 {
			from = journal.FromBody // it saved no call
		}
		return eng.Reset(ctx, ref, journal.ResetRequest{From: from})
	}},
	{"move", func(ctx context.Context, eng *engine.Engine, ref workflow.RunRef) error { return eng.Move(ctx, ref, 1) }},
}

// states are all there are.
var states = []workflow.RunStatus{workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting,
	workflow.StatusDone, workflow.StatusFailed, workflow.StatusChanged, workflow.StatusCancelled}

func run(ctx context.Context, w io.Writer) error {
	line := []string{""}
	for _, t := range tried {
		line = append(line, t.name)
	}
	row(w, line)
	for _, state := range states {
		line = []string{string(state)}
		for _, t := range tried {
			s, ref, err := into(ctx, state) // a new run for each try
			if err != nil {
				return fmt.Errorf("%s: %w", state, err)
			}
			info, err := s.eng.Info(ctx, ref)
			if err != nil || info.Status != state {
				return fmt.Errorf("the run is %s and not %s: %w", info.Status, state, err)
			}
			answer := "yes"
			if err := t.do(ctx, s.eng, ref); err != nil {
				answer = "no"
			}
			line = append(line, answer)
			s.stop()
		}
		row(w, line)
	}
	return nil
}

// row prints one line of the table.
func row(w io.Writer, cells []string) {
	out := fmt.Sprintf("%-10s", cells[0])
	for _, c := range cells[1:] {
		out += fmt.Sprintf("%-8s", c)
	}
	fmt.Fprintln(w, strings.TrimRight(out, " "))
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
