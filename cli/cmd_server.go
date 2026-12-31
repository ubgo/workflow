package cli

import (
	"context"
	"flag"
	"fmt"
	"strconv"
	"strings"
)

func printFeatures(inv *invocation, f featuresJSON) error {
	t := newTable(inv.stdout, "OPERATION", "SUPPORTED", "MISSING")
	for _, o := range f.Operations {
		t.row(o.Operation, strconv.FormatBool(o.Supported), orDash(o.Missing))
	}
	if err := t.flush(); err != nil {
		return err
	}
	fprintf(inv.stdout, "payloads shown: %v\n", f.Payloads)
	return nil
}

func printNodes(inv *invocation, list nodesJSON) error {
	t := newTable(inv.stdout, "NODE", "SEEN", "FLOWS")
	for _, n := range list.Nodes {
		var flows []string
		for _, flow := range sortedKeys(n.Flows) {
			flows = append(flows, fmt.Sprintf("%s%v", flow, n.Flows[flow]))
		}
		t.row(n.Node, formatTime(n.Seen), orDash(strings.Join(flows, " ")))
	}
	return t.flush()
}

// healthCmd prints the health and fails when it is not ok, with --json too.
func healthCmd(*flag.FlagSet) runFunc {
	return func(ctx context.Context, inv *invocation, _ []string) error {
		health, err := getAndPrint(ctx, inv, "health", printHealth)
		if err != nil {
			return err
		}
		if !health.OK {
			return fmt.Errorf("not healthy")
		}
		return nil
	}
}

func printHealth(inv *invocation, h healthJSON) error {
	fprintf(inv.stdout, "ok: %v at %s\n", h.OK, formatTime(h.At))
	if len(h.Stranded) == 0 {
		return nil
	}
	fprintln(inv.stdout, "runs no node serves:")
	return printVersions(inv, h.Stranded)
}
