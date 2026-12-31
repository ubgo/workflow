package cli

import (
	"context"
	"flag"
	"net/http"
	"net/url"
	"strconv"
)

func printVersionList(inv *invocation, list versionsJSON) error {
	return printVersions(inv, list.Versions)
}

func printVersions(inv *invocation, versions []versionCountJSON) error {
	t := newTable(inv.stdout, "FLOW", "PIN", "RUNS", "SERVED", "OLDEST DUE")
	for _, v := range versions {
		t.row(v.Flow, strconv.Itoa(v.Pin), strconv.Itoa(v.Runs), strconv.FormatBool(v.Served), formatTime(v.OldestDue))
	}
	return t.flush()
}

// versionCmd shows which version new runs of a flow start on, after changing
// it when it is asked to.
func versionCmd(*flag.FlagSet) runFunc {
	return func(ctx context.Context, inv *invocation, args []string) error {
		change, err := parseVersionArgs(args[0], args[2:])
		if err != nil {
			return err
		}
		path := "flows/" + url.PathEscape(args[1]) + "/version"
		if change.Mode == "show" {
			_, err := getAndPrint(ctx, inv, path, printFlowVersion)
			return err
		}
		if _, err := inv.api.do(ctx, http.MethodPost, path, change, nil); err != nil {
			return err
		}
		// Show the flow's state after a change too. The change is made by
		// then: a failed read only warns, so a script does not retry it.
		var now flowVersionJSON
		raw, err := inv.api.get(ctx, path, &now)
		if err != nil {
			fprintf(inv.stderr, "version %s: done, but reading the flow back failed: %v\n", change.Mode, err)
			return nil
		}
		return inv.printAnswer(raw, func() error { return printFlowVersion(inv, now) })
	}
}

// versionChange is what the API is asked to do with a flow's version. The mode
// "show" asks for no change.
type versionChange struct {
	Mode    string `json:"mode"`
	Percent *int   `json:"pct,omitempty"` // 0 is a percent too
	Version int    `json:"version,omitempty"`
}

// parseVersionArgs reads the mode and what comes after the flow.
func parseVersionArgs(mode string, rest []string) (versionChange, error) {
	change := versionChange{Mode: mode}
	count, takes := 0, "only a flow"
	switch mode {
	case "show", "follow":
	case "set":
		count, takes = 1, "a flow and a version"
	case "ramp":
		count, takes = 2, "a flow, a version and a percent"
	default:
		return change, usagef("version: %q is not show, set, ramp or follow", mode)
	}
	if len(rest) != count {
		return change, usagef("version %s takes %s", mode, takes)
	}
	if count >= 1 {
		version, err := strconv.Atoi(rest[0])
		if err != nil || version < 1 {
			return change, usagef("version %q is not a version number", rest[0])
		}
		change.Version = version
	}
	if count == 2 {
		percent, err := strconv.Atoi(rest[1])
		if err != nil || percent < 0 || percent > 100 {
			return change, usagef("percent %q is not 0 to 100", rest[1])
		}
		change.Percent = &percent
	}
	return change, nil
}

func printFlowVersion(inv *invocation, v flowVersionJSON) error {
	fprintf(inv.stdout, "%s: new runs start on version %d (%s)", v.Flow, v.Current, v.Mode)
	if v.RampPct > 0 {
		fprintf(inv.stdout, ", %d%% on version %d", v.RampPct, v.Ramp)
	}
	fprintln(inv.stdout)
	for _, l := range v.Log {
		fprintf(inv.stdout, "  %s %s: current %d ramp %d at %d%%\n", formatTime(l.At), orDash(l.By), l.Current, l.Ramp, l.RampPct)
	}
	return nil
}
