package cli

import (
	"context"
	"flag"
	"net/http"
	"net/url"
	"strconv"
)

func versionsCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 0 {
			return usagef("versions takes no arguments")
		}
		var out struct {
			Versions []versionCountJSON `json:"versions"`
		}
		raw, err := e.api.get(ctx, "versions", &out)
		vs := out.Versions
		if err != nil {
			return err
		}
		return e.emit(raw, func() error { return printVersions(e, vs) })
	}
}

func printVersions(e *env, vs []versionCountJSON) error {
	t := newTable(e.out, "FLOW", "PIN", "RUNS", "SERVED", "OLDEST DUE")
	for _, v := range vs {
		t.row(v.Flow, strconv.Itoa(v.Pin), strconv.Itoa(v.Runs), strconv.FormatBool(v.Served), when(v.OldestDue))
	}
	return t.flush()
}

func versionCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) < 2 {
			return usagef("version takes show, set, ramp or follow, then a flow")
		}
		op, flow, rest := args[0], args[1], args[2:]
		path := "flows/" + url.PathEscape(flow) + "/version"
		body := map[string]any{"mode": op}
		switch op {
		case "show":
			if len(rest) != 0 {
				return usagef("version show takes only a flow")
			}
		case "set":
			if len(rest) != 1 {
				return usagef("version set takes a flow and a version")
			}
		case "ramp":
			if len(rest) != 2 {
				return usagef("version ramp takes a flow, a version and a percent")
			}
		case "follow":
			if len(rest) != 0 {
				return usagef("version follow takes only a flow")
			}
		default:
			return usagef("version: %q is not show, set, ramp or follow", op)
		}
		if len(rest) > 0 {
			v, err := strconv.Atoi(rest[0])
			if err != nil || v < 1 {
				return usagef("version %q is not a version number", rest[0])
			}
			body["version"] = v
		}
		if len(rest) > 1 {
			pct, err := strconv.Atoi(rest[1])
			if err != nil || pct < 0 || pct > 100 {
				return usagef("percent %q is not 0 to 100", rest[1])
			}
			body["pct"] = pct
		}
		var fv flowVersionJSON
		var raw []byte
		var err error
		if op != "show" {
			if _, err := e.api.do(ctx, http.MethodPost, path, body, nil); err != nil {
				return err
			}
		}
		// Show the flow's state after a change too. The change is made by
		// then: a failed read only warns, so a script does not retry it.
		raw, err = e.api.get(ctx, path, &fv)
		if err != nil {
			if op == "show" {
				return err
			}
			fprintf(e.errw, "version %s: done, but reading the flow back failed: %v\n", op, err)
			return nil
		}
		return e.emit(raw, func() error {
			fprintf(e.out, "%s: new runs start on version %d (%s)", fv.Flow, fv.Current, fv.Mode)
			if fv.RampPct > 0 {
				fprintf(e.out, ", %d%% on version %d", fv.RampPct, fv.Ramp)
			}
			fprintln(e.out)
			for _, l := range fv.Log {
				fprintf(e.out, "  %s %s: current %d ramp %d at %d%%\n", when(l.At), dash(l.By), l.Current, l.Ramp, l.RampPct)
			}
			return nil
		})
	}
}
