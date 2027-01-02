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
	takes   argumentCount
	flags   flagsFunc
}

// runFunc runs a command with its positional arguments, whose number was
// checked.
type runFunc func(ctx context.Context, inv *invocation, args []string) error

// flagsFunc registers a command's own flags and returns the function that
// runs it once they are parsed.
type flagsFunc func(fs *flag.FlagSet) runFunc

// argumentCount is how many positional arguments a command takes.
type argumentCount struct {
	min, max int
	what     string // for the refusal of any other number: "inspect takes one run id"
}

// noLimit is the max of a command that checks the number itself, because it
// depends on a flag or on the first argument.
const noLimit = -1

var (
	noArguments = argumentCount{0, 0, "no arguments"}
	runOrFilter = argumentCount{0, noLimit, ""}
	pauseTarget = argumentCount{0, 0, "exactly one of --queue, --flow or --default"}
)

// check refuses args when there are too few or too many of them for the
// command called name.
func (c argumentCount) check(name string, args []string) error {
	if len(args) < c.min || c.max != noLimit && len(args) > c.max {
		return usagef("%s takes %s", name, c.what)
	}
	return nil
}

// commands is every subcommand, in usage order.
func commands() []command {
	return []command{
		{"features", "", "what the server's backend can do, operation by operation", noArguments, show("features", printFeatures)},
		{"runs", "", "list runs (filters below)", noArguments, listCmd("runs", true)},
		{"failures", "", "list failed runs", noArguments, listCmd("failures", false)},
		{"changed", "", "list runs whose code no longer matches their history", noArguments, listCmd("changed", false)},
		{"inspect", "RUN", "show one run, its error, what to do, and its calls", argumentCount{1, 1, "one run id"}, inspectCmd},
		{"cancel", "RUN | --all", "cancel a run, or every run a filter matches", runOrFilter, changeRunsCmd("cancel")},
		{"resume", "RUN | --all", "resume a changed or failed run, or every one a filter matches", runOrFilter, changeRunsCmd("resume")},
		{"reset", "RUN [--from KEY]", "start a run again from a call; --preview shows what would run again, and without --from it lists where a failed run may begin", argumentCount{1, 1, "one run id"}, resetCmd},
		{"move", "RUN VERSION", "pin a run to another served version of its flow", argumentCount{2, 2, "a run id and a version"}, moveCmd},
		{"send", "RUN SIGNAL JSON", "send a signal to a run", argumentCount{3, 3, "a run id, a signal name and its value as JSON, null when it carries nothing"}, sendCmd},
		{"prune", "--before TIME", "forget ended runs that ended before a time", noArguments, pruneCmd},
		{"pause", "--queue Q | --flow F | --default", "pause a queue, a flow or the default queue", pauseTarget, pauseCmd("pause", "pause")},
		{"unpause", "--queue Q | --flow F | --default", "lift the pause on a queue, a flow or the default queue", pauseTarget, pauseCmd("unpause", "resume")},
		{"pauses", "", "list the pauses", noArguments, show("pauses", printPauses)},
		{"queues", "", "runs per queue and the oldest due", noArguments, show("queues", printQueues)},
		{"schedules", "", "list schedules with their next fire", noArguments, show("schedules", printScheduleList)},
		{"schedule", "FLOW NAME [pause|resume|delete]", "show, pause, resume or delete one schedule", argumentCount{2, 3, "a flow, a name and an optional pause, resume or delete"}, scheduleCmd},
		{"trigger", "FLOW NAME", "fire a schedule now", argumentCount{2, 2, "a flow and a schedule name"}, triggerCmd},
		{"nodes", "", "the nodes that are online and what they serve", noArguments, show("nodes", printNodes)},
		{"versions", "", "live runs per flow and pinned version", noArguments, show("versions", printVersionList)},
		{"version", "show|set|ramp|follow FLOW [V] [PCT]", "show or set which version new runs of a flow start on", argumentCount{2, noLimit, "show, set, ramp or follow, then a flow"}, versionCmd},
		{"health", "", "whether the backend answers; exit 1 when not ok", noArguments, healthCmd},
	}
}

// show is a command that only reads path and prints the answer.
func show[T any](path string, printTable func(*invocation, T) error) flagsFunc {
	return func(*flag.FlagSet) runFunc {
		return func(ctx context.Context, inv *invocation, _ []string) error {
			_, err := getAndPrint(ctx, inv, path, printTable)
			return err
		}
	}
}

// getAndPrint reads path, prints the answer (as it came with --json, else
// with printTable) and returns it.
func getAndPrint[T any](ctx context.Context, inv *invocation, path string, printTable func(*invocation, T) error) (T, error) {
	var answer T
	raw, err := inv.api.get(ctx, path, &answer)
	if err != nil {
		return answer, err
	}
	return answer, inv.printAnswer(raw, func() error { return printTable(inv, answer) })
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
