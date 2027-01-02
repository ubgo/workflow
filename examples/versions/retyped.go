package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// snippet:retyped
// Course is the state of version 1: each year of a pupil has one teacher.
type Course struct {
	Pupil   string `json:"pupil"`
	Years   int    `json:"years"`
	Teacher string `json:"teacher"`
}

// CourseWrong has the list under the old name. Every run of version 1 stops on it.
type CourseWrong struct {
	Pupil    string   `json:"pupil"`
	Years    int      `json:"years"`
	Teachers []string `json:"teacher"`
}

// CourseV2 has the list under a name of its own, beside the old field.
type CourseV2 struct {
	Pupil    string   `json:"pupil"`
	Years    int      `json:"years"`
	Teacher  string   `json:"teacher,omitempty"` // only in a state of version 1
	Teachers []string `json:"teachers,omitempty"`
}

// courseV2 brings a state of version 1 into the new form, once.
func courseV2() workflow.Flow[CourseV2, string] {
	return course(func(c *CourseV2) int {
		if c.Teacher != "" {
			c.Teachers, c.Teacher = []string{c.Teacher}, ""
		}
		c.Years--
		return c.Years
	}, workflow.Version(2), workflow.ContinueFrom(1))
}

// snippet:end

func courseV1() workflow.Flow[Course, string] {
	return course(func(c *Course) int { c.Years--; return c.Years })
}

func courseWrong() workflow.Flow[CourseWrong, string] {
	return course(func(c *CourseWrong) int { c.Years--; return c.Years }, workflow.Version(2), workflow.ContinueFrom(1))
}

// course is a flow that goes on as new each year. after changes the state at the end of a
// year and says how many years are left.
func course[State any](after func(*State) int, opts ...workflow.DefineOption) workflow.Flow[State, string] {
	self := workflow.Ref[State, string]("course")
	return workflow.Define("course", func(ctx workflow.Ctx, s State) (string, error) {
		if err := workflow.Sleep(ctx, "year", 365*24*time.Hour); err != nil {
			return "", err
		}
		if after(&s) <= 0 {
			return fmt.Sprintf("%+v", s), nil
		}
		return "", self.ContinueAsNew(ctx, s)
	}, opts...)
}

// runCourse deploys the wrong version 2 in the middle of a year, and then the right one.
func runCourse(ctx context.Context, w io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	clk := clock.NewFake(time.Date(2027, 9, 1, 9, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(clk))

	// during is a process with these versions of the flow, for as long as do runs.
	during := func(do func(*engine.Engine) error, flows ...workflow.Definition) error {
		eng := engine.New(be, engine.Clock(clk))
		worker := eng.Worker()
		if err := worker.Register(flows...); err != nil {
			return err
		}
		ended := make(chan error, 1)
		go func() { ended <- worker.Start(ctx) }()
		return errors.Join(do(eng), eng.Idle(ctx), worker.Drain(ctx), <-ended)
	}
	var run workflow.RunRef
	show := func(eng *engine.Engine, what string) error {
		if err := eng.Idle(ctx); err != nil {
			return err
		}
		row, err := eng.Get(ctx, run)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(w, "%s: %s, on version %d\n", what, row.Status, row.Pin)
		return err
	}

	if err := during(func(eng *engine.Engine) error {
		h, err := courseV1().Start(ctx, eng, Course{Pupil: "ann", Years: 2, Teacher: "ines"})
		run = h.Ref()
		return errors.Join(err, show(eng, "september, version 1"))
	}, courseV1()); err != nil {
		return err
	}
	if err := during(func(eng *engine.Engine) error {
		err := show(eng, "the wrong version 2 is there")
		clk.Advance(365 * 24 * time.Hour)
		return errors.Join(err, show(eng, "a year later"))
	}, courseV1(), courseWrong()); err != nil {
		return err
	}
	return during(func(eng *engine.Engine) error {
		// A run that could not read its input made no call yet, so Resume has nothing to go on over.
		err := errors.Join(eng.Reset(ctx, run, journal.ResetRequest{From: journal.FromBody}), show(eng, "the right version 2, and a reset"))
		clk.Advance(365 * 24 * time.Hour)
		if err := errors.Join(err, eng.Idle(ctx)); err != nil {
			return err
		}
		out, err := courseV2().Attach(eng, run).Result(ctx)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(w, out)
		return err
	}, courseV1(), courseV2())
}
