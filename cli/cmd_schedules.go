package cli

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
)

// schedulePath is the path of one schedule, escaped.
func schedulePath(flow, name string) string {
	return "schedules/" + url.PathEscape(flow) + "/" + url.PathEscape(name)
}

func printScheduleList(inv *invocation, list schedulesJSON) error {
	if err := printSchedules(inv, list.Schedules); err != nil {
		return err
	}
	for _, name := range list.Damaged {
		if _, err := fmt.Fprintf(inv.stdout, "%s cannot be read and starts nothing: the server's log says why\n", name); err != nil {
			return err
		}
	}
	return nil
}

func printSchedules(inv *invocation, schedules []scheduleJSON) error {
	t := newTable(inv.stdout, "FLOW", "NAME", "CRON", "ZONE", "NEXT", "PAUSED", "LAST RUN")
	for _, s := range schedules {
		t.row(s.Flow, s.Name, s.Expr, orDash(s.Zone), formatTime(s.Next), strconv.FormatBool(s.Paused), orDash(s.LastRun))
	}
	return t.flush()
}

// scheduleCmd shows one schedule, or does to it what the third argument says.
func scheduleCmd(*flag.FlagSet) runFunc {
	return func(ctx context.Context, inv *invocation, args []string) error {
		path, op := schedulePath(args[0], args[1]), "show"
		if len(args) == 3 {
			op = args[2]
		}
		var raw []byte
		var err error
		switch op {
		case "show":
			_, err = getAndPrint(ctx, inv, path, func(inv *invocation, s scheduleJSON) error {
				return printSchedules(inv, []scheduleJSON{s})
			})
			return err
		case "pause", "resume":
			raw, err = inv.api.do(ctx, http.MethodPost, path+"/"+op, nil, nil)
		case "delete":
			raw, err = inv.api.do(ctx, http.MethodDelete, path, nil, nil)
		default:
			return usagef("schedule: %q is not show, pause, resume or delete", op)
		}
		if err != nil {
			return err
		}
		return inv.printAnswer(raw, func() error { fprintf(inv.stdout, "%s: %s/%s\n", op, args[0], args[1]); return nil })
	}
}

func triggerCmd(*flag.FlagSet) runFunc {
	return func(ctx context.Context, inv *invocation, args []string) error {
		var out struct {
			Run string `json:"run"`
		}
		raw, err := inv.api.do(ctx, http.MethodPost, schedulePath(args[0], args[1])+"/trigger", nil, &out)
		if err != nil {
			return err
		}
		return inv.printAnswer(raw, func() error { fprintf(inv.stdout, "started %s\n", out.Run); return nil })
	}
}
