package cli

import (
	"context"
	"flag"
	"net/http"
	"strconv"
)

// postPause posts a pause or its lifting for a queue, a flow or the
// default queue.
func postPause(ctx context.Context, inv *invocation, op string, p pauseJSON) error {
	raw, err := inv.api.do(ctx, http.MethodPost, op, p, nil)
	if err != nil {
		return err
	}
	what, name := "queue "+p.Queue, op
	switch {
	case p.Flow != "":
		what = "flow " + p.Flow
	case p.Default:
		what = "the default queue"
	}
	if op == "resume" {
		name = "unpause"
	}
	return inv.printAnswer(raw, func() error { fprintf(inv.stdout, "%s: %s\n", name, what); return nil })
}

// pauseCmd is pause (op "pause") or unpause (op "resume", the API's route
// for lifting a pause). Each has its own command, so a run filter never
// reads as a pause target.
func pauseCmd(op string) func(*flag.FlagSet) func(context.Context, *invocation, []string) error {
	name := "pause"
	if op == "resume" {
		name = "unpause"
	}
	return func(fs *flag.FlagSet) func(context.Context, *invocation, []string) error {
		queue := fs.String("queue", "", name+" this queue")
		flow := fs.String("flow", "", name+" this flow")
		def := fs.Bool("default", false, name+" the default queue (the queue of runs that name none)")
		return func(ctx context.Context, inv *invocation, args []string) error {
			n := 0
			for _, set := range []bool{*queue != "", *flow != "", *def} {
				if set {
					n++
				}
			}
			if len(args) != 0 || n != 1 {
				return usagef("%s takes exactly one of --queue, --flow or --default", name)
			}
			return postPause(ctx, inv, op, pauseJSON{Queue: *queue, Flow: *flow, Default: *def})
		}
	}
}

func pausesCmd(*flag.FlagSet) func(context.Context, *invocation, []string) error {
	return func(ctx context.Context, inv *invocation, args []string) error {
		if len(args) != 0 {
			return usagef("pauses takes no arguments")
		}
		var out struct {
			Paused []pauseJSON `json:"paused"`
		}
		raw, err := inv.api.get(ctx, "pauses", &out)
		ps := out.Paused
		if err != nil {
			return err
		}
		return inv.printAnswer(raw, func() error {
			t := newTable(inv.stdout, "QUEUE", "FLOW")
			for _, p := range ps {
				q := orDash(p.Queue)
				if p.Default {
					q = "(default)"
				}
				t.row(q, orDash(p.Flow))
			}
			return t.flush()
		})
	}
}

func queuesCmd(*flag.FlagSet) func(context.Context, *invocation, []string) error {
	return func(ctx context.Context, inv *invocation, args []string) error {
		if len(args) != 0 {
			return usagef("queues takes no arguments")
		}
		var q queuesJSON
		raw, err := inv.api.get(ctx, "queues", &q)
		if err != nil {
			return err
		}
		return inv.printAnswer(raw, func() error {
			t := newTable(inv.stdout, "QUEUE", "QUEUED", "DELAYED", "RUNNING", "WAITING", "FAILED", "CHANGED", "OLDEST DUE", "PAUSED")
			for _, r := range q.Queues {
				t.row(r.Name, strconv.Itoa(r.Queued), strconv.Itoa(r.Delayed), strconv.Itoa(r.Running), strconv.Itoa(r.Waiting),
					strconv.Itoa(r.Failed), strconv.Itoa(r.Changed), formatTime(r.OldestDue), strconv.FormatBool(r.Paused))
			}
			if err := t.flush(); err != nil {
				return err
			}
			if q.Truncated {
				fprintf(inv.stdout, "counted the first %d runs only\n", q.Scanned)
			}
			return nil
		})
	}
}
