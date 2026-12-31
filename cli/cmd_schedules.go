package cli

import (
	"context"
	"flag"
	"net/http"
	"net/url"
	"strconv"
)

// schedulePath is the path of one schedule, escaped.
func schedulePath(flow, name string) string {
	return "schedules/" + url.PathEscape(flow) + "/" + url.PathEscape(name)
}

func printSchedules(e *env, ss []scheduleJSON) error {
	t := newTable(e.out, "FLOW", "NAME", "CRON", "ZONE", "NEXT", "PAUSED", "LAST RUN")
	for _, s := range ss {
		t.row(s.Flow, s.Name, s.Expr, dash(s.Zone), when(s.Next), strconv.FormatBool(s.Paused), dash(s.LastRun))
	}
	return t.flush()
}

func schedulesCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 0 {
			return usagef("schedules takes no arguments")
		}
		var out struct {
			Schedules []scheduleJSON `json:"schedules"`
		}
		raw, err := e.api.get(ctx, "schedules", &out)
		ss := out.Schedules
		if err != nil {
			return err
		}
		return e.emit(raw, func() error { return printSchedules(e, ss) })
	}
}

func scheduleCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 2 && len(args) != 3 {
			return usagef("schedule takes a flow, a name and an optional pause, resume or delete")
		}
		p := schedulePath(args[0], args[1])
		op := "show"
		if len(args) == 3 {
			op = args[2]
		}
		var (
			raw []byte
			err error
			s   scheduleJSON
		)
		switch op {
		case "show":
			raw, err = e.api.get(ctx, p, &s)
		case "pause", "resume":
			raw, err = e.api.do(ctx, http.MethodPost, p+"/"+op, nil, nil)
		case "delete":
			raw, err = e.api.do(ctx, http.MethodDelete, p, nil, nil)
		default:
			return usagef("schedule: %q is not show, pause, resume or delete", op)
		}
		if err != nil {
			return err
		}
		return e.emit(raw, func() error {
			if op != "show" {
				fprintf(e.out, "%s: %s/%s\n", op, args[0], args[1])
				return nil
			}
			return printSchedules(e, []scheduleJSON{s})
		})
	}
}

func triggerCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 2 {
			return usagef("trigger takes a flow and a schedule name")
		}
		var out struct {
			Run string `json:"run"`
		}
		raw, err := e.api.do(ctx, http.MethodPost, schedulePath(args[0], args[1])+"/trigger", nil, &out)
		if err != nil {
			return err
		}
		return e.emit(raw, func() error { fprintf(e.out, "started %s\n", out.Run); return nil })
	}
}
