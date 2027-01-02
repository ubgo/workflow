package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

const year = 365 * 24 * time.Hour

// Charge asks for the rent of a year.
type Charge func(ctx workflow.Ctx, year int) error

// snippet:rent
// goesOnFirst is the wrong order: the next year begins at once, on the version of today, and
// that one waits. A deploy in these twelve months reaches the rent after the next.
func goesOnFirst(charge Charge, opts ...workflow.DefineOption) workflow.Flow[int, string] {
	return workflow.Define("rent.late", func(ctx workflow.Ctx, y int) (string, error) {
		if err := workflow.Sleep(ctx, "january", year); err != nil {
			return "", err
		}
		if err := charge(ctx, y); err != nil {
			return "", err
		}
		return "", workflow.Ref[int, string]("rent.late").ContinueAsNew(ctx, y+1)
	}, opts...)
}

// waitsFirst is the right one: it charges, waits, and goes on when the next rent is due. So
// start the first year when its rent is due, with At.
func waitsFirst(charge Charge, opts ...workflow.DefineOption) workflow.Flow[int, string] {
	return workflow.Define("rent", func(ctx workflow.Ctx, y int) (string, error) {
		if err := charge(ctx, y); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "january", year); err != nil {
			return "", err
		}
		return "", workflow.Ref[int, string]("rent").ContinueAsNew(ctx, y+1)
	}, opts...)
}

// snippet:end

// runRent deploys version 2 of both in the summer of 2028.
func runRent(ctx context.Context, w io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	clk := clock.NewFake(time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(clk))
	paid := make(chan string, 20)
	charge := func(ctx workflow.Ctx, y int) error {
		version := workflow.Info(ctx).Version
		flow := workflow.Info(ctx).Flow
		_, err := workflow.Run(ctx, "charge", func(context.Context) (string, error) {
			paid <- fmt.Sprintf("%s: %d by version %d", flow, y, version)
			return "paid", nil
		})
		return err
	}
	// during is a process with these versions of the two flows, while the time goes by.
	during := func(start func(*engine.Engine) error, goes []time.Duration, flows ...workflow.Definition) error {
		eng := engine.New(be, engine.Clock(clk))
		worker := eng.Worker()
		if err := worker.Register(flows...); err != nil {
			return err
		}
		ended := make(chan error, 1)
		go func() { ended <- worker.Start(ctx) }()
		err := errors.Join(start(eng), eng.Idle(ctx))
		for _, d := range goes {
			clk.Advance(d)
			err = errors.Join(err, eng.Idle(ctx))
		}
		return errors.Join(err, worker.Drain(ctx), <-ended)
	}
	old := []workflow.Definition{goesOnFirst(charge), waitsFirst(charge)}
	err := during(func(eng *engine.Engine) error {
		_, err := goesOnFirst(charge).Start(ctx, eng, 2028)
		_, err2 := waitsFirst(charge).Start(ctx, eng, 2028, workflow.At(clk.Now().Add(year)))
		return errors.Join(err, err2)
	}, []time.Duration{year, year / 2}, old...)
	if err != nil {
		return err
	}
	two := []workflow.DefineOption{workflow.Version(2), workflow.ContinueFrom(1)}
	err = during(func(*engine.Engine) error { return nil }, []time.Duration{year / 2, year},
		append(old, goesOnFirst(charge, two...), waitsFirst(charge, two...))...)
	if err != nil {
		return err
	}
	close(paid)
	by := map[string][]string{}
	for line := range paid {
		flow, rent, _ := strings.Cut(line, ": ")
		by[flow] = append(by[flow], rent)
	}
	for _, flow := range []string{"rent.late", "rent"} {
		fmt.Fprintf(w, "%s: %s\n", flow, strings.Join(by[flow], ", "))
	}
	return nil
}
