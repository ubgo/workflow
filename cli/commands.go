package cli

import (
	"context"
	"flag"
	"strings"
)

// command is one subcommand.
type command struct {
	name    string
	args    string // positional arguments, for usage
	summary string
	// flags registers the command's own flags and returns the function
	// that runs it with the positional arguments.
	flags func(fs *flag.FlagSet) func(ctx context.Context, inv *invocation, args []string) error
}

// commands is every subcommand, in usage order.
func commands() []command {
	return []command{
		{"features", "", "what the server's backend can do, operation by operation", featuresCmd},
		{"runs", "", "list runs (filters below)", listCmd("runs", true)},
		{"failures", "", "list failed runs", listCmd("failures", false)},
		{"changed", "", "list runs whose code no longer matches their history", listCmd("changed", false)},
		{"inspect", "RUN", "show one run, its error, what to do, and its calls", inspectCmd},
		{"cancel", "RUN | --all", "cancel a run, or every run a filter matches", changeRunsCmd("cancel")},
		{"resume", "RUN | --all", "resume a changed or failed run, or every one a filter matches", changeRunsCmd("resume")},
		{"reset", "RUN --from KEY", "start a run again from a call; --preview shows what would run again", resetCmd},
		{"move", "RUN VERSION", "pin a run to another served version of its flow", moveCmd},
		{"send", "RUN SIGNAL [JSON]", "send a signal to a run", sendCmd},
		{"prune", "--before TIME", "forget ended runs that ended before a time", pruneCmd},
		{"pause", "--queue Q | --flow F | --default", "pause a queue, a flow or the default queue", pauseCmd("pause")},
		{"unpause", "--queue Q | --flow F | --default", "lift the pause on a queue, a flow or the default queue", pauseCmd("resume")},
		{"pauses", "", "list the pauses", pausesCmd},
		{"queues", "", "runs per queue and the oldest due", queuesCmd},
		{"schedules", "", "list schedules with their next fire", schedulesCmd},
		{"schedule", "FLOW NAME [pause|resume|delete]", "show, pause, resume or delete one schedule", scheduleCmd},
		{"trigger", "FLOW NAME", "fire a schedule now", triggerCmd},
		{"nodes", "", "the nodes that are online and what they serve", nodesCmd},
		{"versions", "", "live runs per flow and pinned version", versionsCmd},
		{"version", "show|set|ramp|follow FLOW [V] [PCT]", "show or set which version new runs of a flow start on", versionCmd},
		{"health", "", "whether the backend answers; exit 1 when not ok", healthCmd},
	}
}

// printAnswer prints raw when --json is on, else calls table. The --json output
// is the server's JSON with the characters a terminal acts on escaped
// (escapeJSON); api.do already refused an answer that is not JSON.
func (inv *invocation) printAnswer(raw []byte, table func() error) error {
	if inv.asJSON {
		writeRaw(inv.stdout, escapeJSON(strings.TrimSpace(string(raw))))
		return nil
	}
	return table()
}

// --- commands ---
