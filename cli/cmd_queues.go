package cli

import (
	"context"
	"flag"
	"net/http"
	"strconv"
)

// pauseCmd is the command called name, pause or unpause; route is where the
// API takes it (it lifts a pause at "resume"). Each has its own command, so a
// run filter never reads as a pause target.
func pauseCmd(name, route string) flagsFunc {
	return func(fs *flag.FlagSet) runFunc {
		queue := fs.String("queue", "", name+" this queue")
		flow := fs.String("flow", "", name+" this flow")
		defaultQueue := fs.Bool("default", false, name+" the default queue (the queue of runs that name none)")
		return func(ctx context.Context, inv *invocation, _ []string) error {
			targets := 0
			for _, set := range []bool{*queue != "", *flow != "", *defaultQueue} {
				if set {
					targets++
				}
			}
			if targets != 1 {
				return usagef("%s takes %s", name, pauseTarget.what)
			}
			target := pauseJSON{Queue: *queue, Flow: *flow, Default: *defaultQueue}
			raw, err := inv.api.do(ctx, http.MethodPost, route, target, nil)
			if err != nil {
				return err
			}
			return inv.printAnswer(raw, func() error { fprintf(inv.stdout, "%s: %s\n", name, target.describe()); return nil })
		}
	}
}

// describe names what is paused.
func (p pauseJSON) describe() string {
	switch {
	case p.Flow != "":
		return "flow " + p.Flow
	case p.Default:
		return "the default queue"
	}
	return "queue " + p.Queue
}

func printPauses(inv *invocation, list pausesJSON) error {
	t := newTable(inv.stdout, "QUEUE", "FLOW")
	for _, p := range list.Paused {
		queue := orDash(p.Queue)
		if p.Default {
			queue = "(default)"
		}
		t.row(queue, orDash(p.Flow))
	}
	return t.flush()
}

func printQueues(inv *invocation, list queuesJSON) error {
	t := newTable(inv.stdout, "QUEUE", "QUEUED", "DELAYED", "RUNNING", "WAITING", "FAILED", "CHANGED", "OLDEST DUE", "PAUSED")
	for _, q := range list.Queues {
		t.row(q.Name, strconv.Itoa(q.Queued), strconv.Itoa(q.Delayed), strconv.Itoa(q.Running), strconv.Itoa(q.Waiting),
			strconv.Itoa(q.Failed), strconv.Itoa(q.Changed), formatTime(q.OldestDue), strconv.FormatBool(q.Paused))
	}
	if err := t.flush(); err != nil {
		return err
	}
	if list.Truncated {
		fprintf(inv.stdout, "counted the first %d runs only\n", list.Scanned)
	}
	printDamaged(inv, list.Damaged)
	return nil
}
