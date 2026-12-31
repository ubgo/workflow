package cli

import (
	"context"
	"flag"
	"fmt"
	"strconv"
	"strings"
)

func featuresCmd(*flag.FlagSet) func(context.Context, *invocation, []string) error {
	return func(ctx context.Context, inv *invocation, args []string) error {
		if len(args) != 0 {
			return usagef("features takes no arguments")
		}
		var f featuresJSON
		raw, err := inv.api.get(ctx, "features", &f)
		if err != nil {
			return err
		}
		return inv.printAnswer(raw, func() error {
			t := newTable(inv.stdout, "OPERATION", "SUPPORTED", "MISSING")
			for _, o := range f.Operations {
				t.row(o.Operation, strconv.FormatBool(o.Supported), orDash(o.Missing))
			}
			if err := t.flush(); err != nil {
				return err
			}
			fprintf(inv.stdout, "payloads shown: %v\n", f.Payloads)
			return nil
		})
	}
}

func nodesCmd(*flag.FlagSet) func(context.Context, *invocation, []string) error {
	return func(ctx context.Context, inv *invocation, args []string) error {
		if len(args) != 0 {
			return usagef("nodes takes no arguments")
		}
		var out struct {
			Nodes []nodeJSON `json:"nodes"`
		}
		raw, err := inv.api.get(ctx, "nodes", &out)
		ns := out.Nodes
		if err != nil {
			return err
		}
		return inv.printAnswer(raw, func() error {
			t := newTable(inv.stdout, "NODE", "SEEN", "FLOWS")
			for _, n := range ns {
				var fl []string
				for _, k := range sortedFlowKeys(n.Flows) {
					fl = append(fl, fmt.Sprintf("%s%v", k, n.Flows[k]))
				}
				t.row(n.Node, formatTime(n.Seen), orDash(strings.Join(fl, " ")))
			}
			return t.flush()
		})
	}
}

// sortedFlowKeys is m's keys in order.
func sortedFlowKeys(m map[string][]int) []string { return sortedKeys(m) }

func healthCmd(*flag.FlagSet) func(context.Context, *invocation, []string) error {
	return func(ctx context.Context, inv *invocation, args []string) error {
		if len(args) != 0 {
			return usagef("health takes no arguments")
		}
		var h healthJSON
		raw, err := inv.api.get(ctx, "health", &h)
		if err != nil {
			return err
		}
		if err := inv.printAnswer(raw, func() error {
			fprintf(inv.stdout, "ok: %v at %s\n", h.OK, formatTime(h.At))
			if len(h.Stranded) > 0 {
				fprintln(inv.stdout, "runs no node serves:")
				return printVersions(inv, h.Stranded)
			}
			return nil
		}); err != nil {
			return err
		}
		if !h.OK {
			return fmt.Errorf("not healthy")
		}
		return nil
	}
}
