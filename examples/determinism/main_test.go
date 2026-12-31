package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// The program runs, and every output block of its guide is what it prints.
func TestGuideShowsTheRealOutput(t *testing.T) {
	var out bytes.Buffer
	if err := run(context.Background(), &out); err != nil {
		t.Fatal(err)
	}
	page, err := os.ReadFile("../../docs/concepts/determinism.md")
	if err != nil {
		t.Fatal(err)
	}
	blocks := regexp.MustCompile("(?s)```text\n(.*?)```").FindAllSubmatch(page, -1)
	if len(blocks) < 5 {
		t.Fatalf("%d output blocks in the guide", len(blocks))
	}
	for _, b := range blocks {
		if !strings.Contains(out.String(), string(b[1])) {
			t.Errorf("the guide shows\n%s\nand the program printed\n%s", b[1], out.String())
		}
	}
}

// Each message of the guide's table: a run waits, and another body continues it.
func TestChangedMessages(t *testing.T) {
	ctx, van := context.Background(), Send{io.Discard, "van"}
	flow := func(calls func(workflow.Ctx) error) workflow.Flow[string, string] {
		return workflow.Define("ship", func(ctx workflow.Ctx, _ string) (string, error) {
			if err := calls(ctx); err != nil {
				return "", err
			}
			return "", workflow.Sleep(ctx, "pickup", time.Hour)
		})
	}
	send := func(id string, s Send, p string) func(workflow.Ctx) error {
		return func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, id, s, Parcel{ID: p})
			return err
		}
	}
	returns := workflow.Define("ship", func(workflow.Ctx, string) (string, error) { return "", nil })
	for want, now := range map[string]workflow.Flow[string, string]{
		"new call bike#0 while saved call van#0 was not reached":         flow(send("bike", van, "p-1")),
		"van#0 was saved with another input (fields id)":                 flow(send("van", van, "p-2")),
		`van#0 was saved as "send.van", the code now calls "send.truck"`: flow(send("van", Send{io.Discard, "truck"}, "p-1")),
		"the flow returned while saved call van#0 was not reached":       returns,
	} {
		store := journal.NewMemoryJournal()
		run := func(fl workflow.Flow[string, string]) error {
			_, err := workflow.RunInline(ctx, fl, "", workflow.Store(store), workflow.RunIDOf("ship-1"))
			return err
		}
		if err := run(flow(send("van", van, "p-1"))); !errors.Is(err, workflow.ErrWaiting) {
			t.Fatal(err)
		}
		if err := run(now); !errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), want) {
			t.Errorf("got %v, want %q", err, want)
		}
	}
}

// Plain Go that computes longer than the grace in a branch stops the run.
func TestLongComputationInABranch(t *testing.T) {
	booked, computed, van := make(chan struct{}), make(chan struct{}), Send{io.Discard, "van"}
	passes := 0
	flow := workflow.Define("ship", func(ctx workflow.Ctx, _ string) (string, error) {
		passes++
		label := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			if passes > 1 {
				<-computed // the long computation: it takes longer than the pass waits
			}
			return workflow.Run(ctx, "label", func(context.Context) (string, error) {
				close(booked)
				return "l", nil
			})
		})
		if _, err := workflow.Run(ctx, "slow", func(context.Context) (bool, error) {
			<-booked // the branch's call is saved in the first pass
			return true, nil
		}); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "pickup", time.Hour); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "van", van, Parcel{ID: "p-1"}); err != nil {
			return "", err
		}
		return label.Get(ctx)
	})
	_, err := workflow.RunInline(context.Background(), flow, "", workflow.Clock(clock.NewFake(time.Unix(0, 0))), workflow.Grace(20*time.Millisecond))
	close(computed)
	if !errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), "waited 20ms while no call ran") {
		t.Fatal(err)
	}
}

// A raw goroutine that makes a saved call is refused in a test.
func TestRawGoroutine(t *testing.T) {
	flow := workflow.Define("ship", func(ctx workflow.Ctx, _ string) (string, error) {
		done := make(chan error)
		go func() {
			_, err := workflow.Do(ctx, "van", Send{io.Discard, "van"}, Parcel{ID: "p-1"})
			done <- err
		}()
		return "", <-done
	})
	if _, err := workflow.RunInline(context.Background(), flow, ""); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatal(err)
	}
}
