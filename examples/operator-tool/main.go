// Command operator-tool is what an operator runs beside the workers: it says
// who holds a full limit, chooses the version new runs get, and keeps histories
// for the check before a deploy. It has no worker of its own. It is code of
// docs/guides/operations.md, docs/start/production.md and docs/start/testing.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/engine/limits"
	"github.com/ubgo/workflow/engine/versions"
	"github.com/ubgo/workflow/memory"
)

// Approved says who has read a report.
var Approved = workflow.NewSignal[string]("approved")

// step is one thing done for a report.
type step string

func (s step) Name() string { return string(s) }

// Keyed implements workflow.Keyed.
func (step) Keyed() bool { return true }

// Run implements workflow.Action.
func (s step) Run(ctx context.Context, account string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New(string(s) + ": called outside a flow, so there is no key")
	}
	return s.request(key, account)
}

// request stands for the request that writes, sends or files the report, once
// for each key.
func (s step) request(_, account string) (string, error) { return string(s) + " " + account, nil }

func reportV1(ctx workflow.Ctx, account string) (string, error) {
	if _, err := workflow.Do(ctx, "write", step("write"), account); err != nil {
		return "", err
	}
	if _, err := workflow.Wait(ctx, "approved", Approved); err != nil {
		return "", err
	}
	return workflow.Do(ctx, "send", step("send"), account)
}

// reportV2 also files the report.
func reportV2(ctx workflow.Ctx, account string) (string, error) {
	if _, err := reportV1(ctx, account); err != nil {
		return "", err
	}
	return workflow.Do(ctx, "file", step("file"), account)
}

// account is the limit: one report of an account at a time.
func account(name string) string { return "account:" + name }

// reports is a version of the flow.
func reports(version int) workflow.Flow[string, string] {
	body := reportV1
	if version == 2 {
		body = reportV2
	}
	return workflow.Define("report", body, workflow.Version(version), workflow.Accepts(Approved)).LimitBy(1, account)
}

// Flows is every flow of the program: the worker registers them, the tool saves
// their histories, and the check before a deploy replays those with them.
func Flows() []workflow.Definition {
	return []workflow.Definition{reports(1), reports(2)}
}

// snippet:holders
// holders says why a queued run does not start.
func holders(ctx context.Context, w io.Writer, eng *engine.Engine, ref workflow.RunRef) error {
	wait, err := limits.WaitOf(ctx, eng.Backend(), ref)
	if err != nil {
		return err
	}
	if wait.Key == "" {
		fmt.Fprintln(w, ref.Key, "waits for no limit")
		return nil
	}
	fmt.Fprintf(w, "%s waits for %s, held by %d run(s)\n", ref.Key, wait.Key, wait.Held)
	for _, h := range wait.Holders {
		info, err := eng.Info(ctx, h.Ref)
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "  %s: %s, %s\n", info.Labels["month"], h.Status, info.WaitingFor)
	}
	if wait.Forever() {
		fmt.Fprintln(w, "  this does not end by itself")
	}
	return nil
}

// snippet:end

// snippet:ramp
// ramp keeps new runs on version from, and sends pct percent of them to version to.
func ramp(ctx context.Context, eng *engine.Engine, flow string, from, to, pct int, by string) error {
	if err := versions.SetCurrent(ctx, eng, flow, from, by); err != nil {
		return err // no live worker serves it, for one
	}
	now, err := versions.Read(ctx, eng.Backend(), flow)
	if err != nil {
		return err
	}
	// Refused if somebody else has changed the setting since it was read.
	return versions.Ramp(ctx, eng, flow, to, pct, by, versions.Expect(now.Rev), versions.Reason("try it out"))
}

// snippet:end

// snippet:save
// save writes histories of the runs in the store to dir, for the replay check.
func save(ctx context.Context, eng *engine.Engine, dir string) (int, error) {
	return history.WriteLive(ctx, eng.Backend(), dir, Flows())
}

// snippet:end

var monday = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)

// work runs a worker with the flows until the function it returns is called.
func work(ctx context.Context, eng *engine.Engine) (stop func(), err error) {
	worker := eng.Worker()
	if err := worker.Register(Flows()...); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); cancel(worker.Start(ctx)) }()
	return func() { cancel(nil); <-ended }, nil
}

func run(ctx context.Context, w io.Writer) error {
	be, clk := memory.New(), clock.NewFake(monday)
	program := engine.New(be, engine.Clock(clk), engine.Node("worker-1"))
	stop, err := work(ctx, program)
	if err != nil {
		return err
	}
	defer stop()
	for _, key := range []string{"january", "february"} {
		if _, err := reports(1).Start(ctx, program, "acme", workflow.Key(key), workflow.Labels(map[string]string{"month": key})); err != nil {
			return err
		}
		if err := program.Idle(ctx); err != nil {
			return err
		}
	}

	tool := engine.New(be, engine.Clock(clk), engine.Node("tool"), engine.StartOnly())
	if err := holders(ctx, w, tool, workflow.RunRef{Flow: "report", Key: "february"}); err != nil {
		return err
	}
	if err := ramp(ctx, tool, "report", 1, 2, 10, "maria"); err != nil {
		return err
	}
	set, err := versions.Read(ctx, be, "report")
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "new runs get version %d, and %d%% of them version %d\n", set.Current, set.RampPct, set.Ramp)
	err = versions.SetCurrent(ctx, tool, "report", 3, "maria")
	fmt.Fprintln(w, "version 3:", err)

	dir, err := os.MkdirTemp("", "histories")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	n, err := save(ctx, tool, dir)
	fmt.Fprintln(w, "histories saved:", n)
	return err
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
