package cli

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// command is one subcommand.
type command struct {
	name    string
	args    string // positional arguments, for usage
	summary string
	// flags registers the command's own flags and returns the function
	// that runs it with the positional arguments.
	flags func(fs *flag.FlagSet) func(ctx context.Context, e *env, args []string) error
}

// commands is every subcommand, in usage order.
func commands() []command {
	return []command{
		{"features", "", "what the server's backend can do, operation by operation", featuresCmd},
		{"runs", "", "list runs (filters below)", listCmd("runs", true)},
		{"failures", "", "list failed runs", listCmd("failures", false)},
		{"changed", "", "list runs whose code no longer matches their history", listCmd("changed", false)},
		{"inspect", "RUN", "show one run, its error, what to do, and its calls", inspectCmd},
		{"cancel", "RUN | --all", "cancel a run, or every run a filter matches", bulkOrOne("cancel")},
		{"resume", "RUN | --all", "resume a changed or failed run, or every one a filter matches", bulkOrOne("resume")},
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

// --- filters ---

// multiFlag collects a repeated flag.
type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

// filter is the run filter flags shared by list and bulk commands.
type filter struct {
	flow             string
	statuses, labels multiFlag
	limit            int
}

func (f *filter) register(fs *flag.FlagSet, withStatus bool) {
	fs.StringVar(&f.flow, "flow", "", "only runs of this flow")
	if withStatus {
		fs.Var(&f.statuses, "status", "only runs in these statuses, comma-separated or repeated")
	}
	fs.Var(&f.labels, "label", "only runs with label key=value, repeatable")
	fs.IntVar(&f.limit, "limit", 0, "at most this many runs (0: a list's page, or all runs with --all)")
}

func (f *filter) set() bool { return f.flow != "" || len(f.statuses) > 0 || len(f.labels) > 0 }

// statusList is the --status values, each split on commas.
func (f *filter) statusList() []string {
	var out []string
	for _, raw := range f.statuses {
		for _, s := range strings.Split(raw, ",") {
			if s = strings.TrimSpace(s); s != "" {
				out = append(out, s)
			}
		}
	}
	return out
}

// check validates what the CLI can check before asking; status names are
// the server's to refuse.
func (f *filter) check() error {
	for _, l := range f.labels {
		if k, _, ok := strings.Cut(l, "="); !ok || k == "" {
			return usagef("--label %q: want key=value", l)
		}
	}
	if f.limit < 0 {
		return usagef("--limit is a count")
	}
	return nil
}

// query is the filter as GET query parameters.
func (f *filter) query() url.Values {
	v := url.Values{}
	if f.flow != "" {
		v.Set("flow", f.flow)
	}
	if st := f.statusList(); len(st) > 0 {
		v.Set("status", strings.Join(st, ","))
	}
	for _, l := range f.labels {
		v.Add("label", l)
	}
	if f.limit > 0 {
		v.Set("limit", strconv.Itoa(f.limit))
	}
	return v
}

// bulkBody is the filter in a bulk POST body.
type bulkBody struct {
	Flow     string            `json:"flow,omitempty"`
	Statuses []string          `json:"statuses,omitempty"`
	Labels   map[string]string `json:"labels,omitempty"`
	Limit    int               `json:"limit,omitempty"`
	After    string            `json:"after,omitempty"`
	DryRun   bool              `json:"dryRun,omitempty"`
}

func (f *filter) body(dry bool) bulkBody {
	b := bulkBody{Flow: f.flow, Statuses: f.statusList(), Limit: f.limit, DryRun: dry}
	for _, l := range f.labels {
		k, v, _ := strings.Cut(l, "=")
		if b.Labels == nil {
			b.Labels = map[string]string{}
		}
		b.Labels[k] = v
	}
	return b
}

// runPath is the path of one run, escaped.
func runPath(id string, rest ...string) string {
	p := "runs/" + url.PathEscape(id)
	for _, r := range rest {
		p += "/" + r
	}
	return p
}

// emit prints raw when --json is on, else calls table. The --json output
// is the server's JSON with the characters a terminal acts on escaped
// (jsonSafe); api.do already refused an answer that is not JSON.
func (e *env) emit(raw []byte, table func() error) error {
	if e.asJSON {
		writeRaw(e.out, jsonSafe(strings.TrimSpace(string(raw))))
		return nil
	}
	return table()
}

// when prints a time, or "-" for none.
func when(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

// dash is s, or "-" when empty.
func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// --- commands ---

func featuresCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 0 {
			return usagef("features takes no arguments")
		}
		var f featuresJSON
		raw, err := e.api.get(ctx, "features", &f)
		if err != nil {
			return err
		}
		return e.emit(raw, func() error {
			t := newTable(e.out, "OPERATION", "SUPPORTED", "MISSING")
			for _, o := range f.Operations {
				t.row(o.Operation, strconv.FormatBool(o.Supported), dash(o.Missing))
			}
			if err := t.flush(); err != nil {
				return err
			}
			fprintf(e.out, "payloads shown: %v\n", f.Payloads)
			return nil
		})
	}
}

func listCmd(path string, withStatus bool) func(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(fs *flag.FlagSet) func(context.Context, *env, []string) error {
		var f filter
		f.register(fs, withStatus)
		after := fs.String("after", "", "start the page after this cursor (the previous page's next, as given)")
		return func(ctx context.Context, e *env, args []string) error {
			if len(args) != 0 {
				return usagef("%s takes no arguments", path)
			}
			if err := f.check(); err != nil {
				return err
			}
			q := f.query()
			if *after != "" {
				q.Set("after", *after)
			}
			p := path
			if len(q) > 0 {
				p += "?" + q.Encode()
			}
			var page pageJSON
			raw, err := e.api.get(ctx, p, &page)
			if err != nil {
				return err
			}
			return e.emit(raw, func() error {
				t := newTable(e.out, "RUN", "FLOW", "STATUS", "PIN", "ATTEMPT", "DUE", "ERROR")
				for _, r := range page.Runs {
					msg := "-"
					if r.Error != nil {
						msg = r.Error.Message
					}
					t.row(r.ID, r.Flow, r.Status, strconv.Itoa(r.Pin), strconv.Itoa(r.Attempt), when(r.DueAt), msg)
				}
				if err := t.flush(); err != nil {
					return err
				}
				if page.Next != "" {
					fprintf(e.out, "more: --after %s\n", page.Next)
				}
				return nil
			})
		}
	}
}

func inspectCmd(fs *flag.FlagSet) func(context.Context, *env, []string) error {
	from := fs.Int("calls-from", 0, "show the calls from this index (the previous page's more: line)")
	limit := fs.Int("calls-limit", 0, "show at most this many calls (the server caps it)")
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 1 {
			return usagef("inspect takes one run id")
		}
		if *from < 0 || *limit < 0 {
			return usagef("--calls-from and --calls-limit are counts")
		}
		q := url.Values{}
		if *from > 0 {
			q.Set("calls_from", strconv.Itoa(*from))
		}
		if *limit > 0 {
			q.Set("calls_limit", strconv.Itoa(*limit))
		}
		p := runPath(args[0])
		if len(q) > 0 {
			p += "?" + q.Encode()
		}
		var d detailJSON
		raw, err := e.api.get(ctx, p, &d)
		if err != nil {
			return err
		}
		return e.emit(raw, func() error { return printDetail(e, d) })
	}
}

// printLimit writes who holds the full limit a run waits for.
func printLimit(e *env, d detailJSON) error {
	if d.Limit == nil {
		return nil
	}
	fprintf(e.out, "\nfull limit %s: %s\n", d.Limit.Key, d.Limit.Summary)
	if d.Limit.Hidden > 0 {
		fprintf(e.out, "holders you may not see: %d\n", d.Limit.Hidden)
	}
	if len(d.Limit.Holders) == 0 {
		return nil
	}
	t := newTable(e.out, "HELD BY", "FLOW", "STATUS", "WAITS FOR CHILD")
	for _, h := range d.Limit.Holders {
		t.row(h.Run, h.Flow, h.Status, dash(h.Child))
	}
	return t.flush()
}

// printDetail writes a run's facts, its error and advice, then its calls.
func printDetail(e *env, d detailJSON) error {
	kv := newTable(e.out)
	kv.row("run", d.ID)
	kv.row("flow", d.Flow)
	kv.row("status", d.Status)
	if d.BodyUnknown {
		kv.row("its work", "may have happened")
	}
	kv.row("pin", strconv.Itoa(d.Pin))
	kv.row("attempt", strconv.Itoa(d.Attempt))
	kv.row("queue", dash(d.Queue))
	kv.row("key", dash(d.Key))
	kv.row("waiting for", dash(d.WaitingFor))
	kv.row("parent", dash(d.Parent))
	if d.ChangedBy != "" {
		kv.row("changed by", d.ChangedBy)
	}
	kv.row("created", when(d.Created))
	kv.row("ended", when(d.Ended))
	for _, k := range sortedKeys(d.Labels) {
		kv.row("label "+k, d.Labels[k])
	}
	if err := kv.flush(); err != nil {
		return err
	}
	if d.Error != nil {
		fprintf(e.out, "\nerror (%s): %s\n", dash(d.Error.Code), d.Error.Message)
	}
	if d.Advice != nil {
		fprintf(e.out, "\nwhat to do: %s\n", d.Advice.Summary)
		for i, s := range d.Advice.Steps {
			note := ""
			if !s.Supported {
				note = " (this backend cannot)"
			}
			fprintf(e.out, "  %d. %s%s\n     %s\n", i+1, s.Title, note, s.Detail)
		}
	}
	if err := printLimit(e, d); err != nil {
		return err
	}
	if d.CancelWait != nil {
		fprintf(e.out, "\nasked to cancel: %s\n", d.CancelWait.Summary)
	}
	if !d.History {
		fprintf(e.out, "\ncalls: the backend does not show history\n")
		return nil
	}
	fprintln(e.out)
	t := newTable(e.out, "CALL", "KIND", "STATUS", "TRIES", "ENDED", "ERROR")
	for _, c := range d.Calls {
		msg := "-"
		if c.Error != nil {
			msg = c.Error.Message
		}
		t.row(c.Key, c.Kind, c.outcome(), strconv.Itoa(c.Tries), when(c.Ended), msg)
	}
	if err := t.flush(); err != nil {
		return err
	}
	if d.CallsNext > 0 || d.CallsFrom > 0 {
		fprintf(e.out, "calls %d to %d of %d\n", d.CallsFrom+1, d.CallsFrom+len(d.Calls), d.CallsTotal)
	}
	if d.CallsNext > 0 {
		fprintf(e.out, "more calls: --calls-from %d\n", d.CallsNext)
	}
	return nil
}

// bulkOrOne is cancel: one run by id, or --all over a filter.
func bulkOrOne(op string) func(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(fs *flag.FlagSet) func(context.Context, *env, []string) error {
		var f filter
		f.register(fs, true)
		all := fs.Bool("all", false, "act on every run the filter matches")
		dry := fs.Bool("dry-run", false, "with --all: count the runs, change nothing")
		return func(ctx context.Context, e *env, args []string) error {
			return oneOrAll(ctx, e, op, args, &f, *all, *dry)
		}
	}
}

// oneOrAll runs op on one run, or on every run a filter matches.
func oneOrAll(ctx context.Context, e *env, op string, args []string, f *filter, all, dry bool) error {
	if err := f.check(); err != nil {
		return err
	}
	if all {
		if len(args) != 0 {
			return usagef("%s --all takes no run id", op)
		}
		if !f.set() {
			return usagef("%s --all needs a filter (--flow, --status or --label)", op)
		}
		b, err := bulkAll(ctx, e, op, f.body(dry))
		if err != nil {
			return err
		}
		raw, err := json.Marshal(b)
		if err != nil {
			return err
		}
		if err := e.emit(raw, func() error {
			if b.DryRun {
				fprintf(e.out, "dry run: %d runs match, nothing changed\n", b.Matched)
			} else {
				fprintf(e.out, "%d matched, %d changed, %d failed\n", b.Matched, b.Changed, b.Failed)
			}
			if b.Next != "" {
				fprintf(e.out, "more runs may match: --limit %d stopped here\n", f.limit)
			}
			return nil
		}); err != nil {
			return err
		}
		// After the output, so --json exits 1 on failures too.
		if b.Failed > 0 {
			return fmt.Errorf("%d runs could not be changed", b.Failed)
		}
		return nil
	}
	if len(args) != 1 {
		return usagef("%s takes one run id, or --all with a filter", op)
	}
	if f.set() || f.limit != 0 || dry {
		return usagef("filters, --limit and --dry-run go with --all")
	}
	return doneCall(ctx, e, runPath(args[0], op), nil, op)
}

// bulkAll sends body until the server has no more runs to go on with, or
// body.Limit runs matched (0: no limit), and returns the sum. An error after
// the first request says what was changed before it.
func bulkAll(ctx context.Context, e *env, op string, body bulkBody) (bulkJSON, error) {
	left := body.Limit
	var sum bulkJSON
	for {
		var b bulkJSON
		if _, err := e.api.do(ctx, http.MethodPost, "runs/"+op, body, &b); err != nil {
			if sum.Changed > 0 {
				err = fmt.Errorf("after %d runs were changed: %w", sum.Changed, err)
			}
			return sum, err
		}
		sum.Matched, sum.Changed, sum.Failed = sum.Matched+b.Matched, sum.Changed+b.Changed, sum.Failed+b.Failed
		sum.DryRun, sum.Next = b.DryRun, b.Next
		if left > 0 {
			if left -= b.Matched; left <= 0 {
				return sum, nil
			}
			body.Limit = left
		}
		if b.Next == "" {
			return sum, nil
		}
		body.After = b.Next
	}
}

// doneCall posts body and prints the run the server answers with.
func doneCall(ctx context.Context, e *env, path string, body any, what string) error {
	var d doneJSON
	raw, err := e.api.do(ctx, http.MethodPost, path, body, &d)
	if err != nil {
		return err
	}
	return e.emit(raw, func() error {
		if d.Run != nil {
			fprintf(e.out, "%s: %s is %s\n", what, d.Run.ID, d.Run.Status)
			return nil
		}
		fprintf(e.out, "%s: ok\n", what)
		return nil
	})
}

// multiList is a repeated flag's values.
func multiList(m multiFlag) []string { return append([]string(nil), m...) }

func resetCmd(fs *flag.FlagSet) func(context.Context, *env, []string) error {
	from := fs.String("from", "", "the call to start again from: a call key such as charge#0, ~start or ~body")
	var next multiFlag
	fs.Var(&next, "next-key", "a call that runs again takes a new key, repeatable")
	keepDone := fs.Bool("keep-done", false, "for each call or spawn made again, keep each unchanged child that ended done")
	drop := fs.Bool("drop-signals", false, "leave the signals that waits at or after --from took as taken in the old attempt (without it they are kept again, in their first order)")
	attempt := fs.Int("attempt", 0, "refuse the reset (409) unless the run is still at this attempt, as its preview showed")
	generation := fs.Int("generation", 0, "refuse the reset (409) unless the run is still at this generation, as its preview showed")
	preview := fs.Bool("preview", false, "show what would run again; change nothing")
	fs.BoolVar(preview, "dry-run", false, "the same as --preview")
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 1 {
			return usagef("reset takes one run id")
		}
		if *from == "" {
			return usagef("reset needs --from (a call key, ~start or ~body)")
		}
		if *preview {
			q := url.Values{"from": {*from}}
			for _, k := range next {
				q.Add("next_key", k)
			}
			if *keepDone {
				q.Set("keep_done", "true")
			}
			if *drop {
				q.Set("drop_signals", "true")
			}
			var p planJSON
			raw, err := e.api.get(ctx, runPath(args[0], "reset-plan")+"?"+q.Encode(), &p)
			if err != nil {
				return err
			}
			return e.emit(raw, func() error { return printPlan(e, p) })
		}
		body := map[string]any{"from": *from, "keepDone": *keepDone, "dropSignals": *drop}
		if *attempt > 0 {
			body["attempt"] = *attempt
		}
		if *generation > 0 {
			body["generation"] = *generation
		}
		if len(next) > 0 {
			body["nextKey"] = multiList(next)
		}
		return doneCall(ctx, e, runPath(args[0], "reset"), body, "reset")
	}
}

// printPlan writes a reset preview.
func printPlan(e *env, p planJSON) error {
	fprintf(e.out, "reset from %s, attempt %d\n", p.From, p.Attempt)
	fprintf(e.out, "the run is at attempt %d, generation %d: pass --attempt %d --generation %d to the reset to refuse it if the run moves on\n",
		p.Run.Attempt, p.Run.Generation, p.Run.Attempt, p.Run.Generation)
	t := newTable(e.out, "RUNS AGAIN", "KIND", "WAS", "NEW KEY", "NOTE")
	for _, c := range p.Again {
		var note []string
		if len(c.DependsOn) > 0 {
			note = append(note, "depends on "+strings.Join(c.DependsOn, ","))
		}
		if len(c.EqualTo) > 0 {
			note = append(note, "equal to "+strings.Join(c.EqualTo, ","))
		}
		if c.Signal != "" {
			note = append(note, "takes signal "+c.Signal)
		}
		if c.Unknown {
			note = append(note, "outcome unknown")
		}
		if c.NoKey {
			note = append(note, "sent again with no key to dedupe it")
		}
		t.row(c.Key, c.Kind, c.Status, dash(c.NewKey), dash(strings.Join(note, "; ")))
	}
	if err := t.flush(); err != nil {
		return err
	}
	if len(p.Kept) > 0 {
		fprintf(e.out, "kept: %s\n", strings.Join(p.Kept, ", "))
	}
	for _, n := range p.Notes {
		fprintf(e.out, "note: %s\n", n)
	}
	if p.NotesHidden > 0 {
		fprintf(e.out, "note: %d more to know before this reset is about runs you may not see: ask someone who may\n", p.NotesHidden)
	}
	printEffects(e.out, p.Effects, p.Hidden)
	if len(p.Unknown) > 0 {
		fprintf(e.out, "unknown outcome (older attempts): %s\n", strings.Join(p.Unknown, ", "))
	}
	if len(p.Raises) > 0 {
		fprintf(e.out, "decline count raised for: %s\n", strings.Join(p.Raises, ", "))
	}
	return nil
}

func moveCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 2 {
			return usagef("move takes a run id and a version")
		}
		v, err := strconv.Atoi(args[1])
		if err != nil || v < 1 {
			return usagef("move: version %q is not a version number", args[1])
		}
		return doneCall(ctx, e, runPath(args[0], "move"), map[string]int{"version": v}, "move")
	}
}

func sendCmd(fs *flag.FlagSet) func(context.Context, *env, []string) error {
	id := fs.String("delivery-id", "", "an id that makes a repeated send a no-op")
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) < 2 || len(args) > 3 {
			return usagef("send takes a run id, a signal name and an optional JSON value")
		}
		body := map[string]any{"signal": args[1]}
		if len(args) == 3 {
			if !json.Valid([]byte(args[2])) {
				return usagef("send: the value is not JSON (quote a string: '\"text\"')")
			}
			body["value"] = rawJSON(args[2])
		}
		if *id != "" {
			body["deliveryId"] = *id
		}
		return doneCall(ctx, e, runPath(args[0], "send"), body, "send")
	}
}

func pruneCmd(fs *flag.FlagSet) func(context.Context, *env, []string) error {
	before := fs.String("before", "", "forget runs that ended before this RFC 3339 time")
	limit := fs.Int("limit", 1000, "at most this many runs")
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 0 {
			return usagef("prune takes no arguments")
		}
		t, err := time.Parse(time.RFC3339, *before)
		if err != nil {
			return usagef("prune needs --before as an RFC 3339 time such as 2026-10-14T09:00:00Z")
		}
		var out struct {
			Pruned int `json:"pruned"`
		}
		raw, err := e.api.do(ctx, http.MethodPost, "runs/prune", map[string]any{"before": t, "limit": *limit}, &out)
		if err != nil {
			return err
		}
		return e.emit(raw, func() error { fprintf(e.out, "pruned %d runs\n", out.Pruned); return nil })
	}
}

// pauseCall posts a pause or its lifting for a queue, a flow or the
// default queue.
func pauseCall(ctx context.Context, e *env, op string, p pauseJSON) error {
	raw, err := e.api.do(ctx, http.MethodPost, op, p, nil)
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
	return e.emit(raw, func() error { fprintf(e.out, "%s: %s\n", name, what); return nil })
}

// pauseCmd is pause (op "pause") or unpause (op "resume", the API's route
// for lifting a pause). Each has its own command, so a run filter never
// reads as a pause target.
func pauseCmd(op string) func(*flag.FlagSet) func(context.Context, *env, []string) error {
	name := "pause"
	if op == "resume" {
		name = "unpause"
	}
	return func(fs *flag.FlagSet) func(context.Context, *env, []string) error {
		queue := fs.String("queue", "", name+" this queue")
		flow := fs.String("flow", "", name+" this flow")
		def := fs.Bool("default", false, name+" the default queue (the queue of runs that name none)")
		return func(ctx context.Context, e *env, args []string) error {
			n := 0
			for _, set := range []bool{*queue != "", *flow != "", *def} {
				if set {
					n++
				}
			}
			if len(args) != 0 || n != 1 {
				return usagef("%s takes exactly one of --queue, --flow or --default", name)
			}
			return pauseCall(ctx, e, op, pauseJSON{Queue: *queue, Flow: *flow, Default: *def})
		}
	}
}

func pausesCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 0 {
			return usagef("pauses takes no arguments")
		}
		var out struct {
			Paused []pauseJSON `json:"paused"`
		}
		raw, err := e.api.get(ctx, "pauses", &out)
		ps := out.Paused
		if err != nil {
			return err
		}
		return e.emit(raw, func() error {
			t := newTable(e.out, "QUEUE", "FLOW")
			for _, p := range ps {
				q := dash(p.Queue)
				if p.Default {
					q = "(default)"
				}
				t.row(q, dash(p.Flow))
			}
			return t.flush()
		})
	}
}

func queuesCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 0 {
			return usagef("queues takes no arguments")
		}
		var q queuesJSON
		raw, err := e.api.get(ctx, "queues", &q)
		if err != nil {
			return err
		}
		return e.emit(raw, func() error {
			t := newTable(e.out, "QUEUE", "QUEUED", "DELAYED", "RUNNING", "WAITING", "FAILED", "CHANGED", "OLDEST DUE", "PAUSED")
			for _, r := range q.Queues {
				t.row(r.Name, strconv.Itoa(r.Queued), strconv.Itoa(r.Delayed), strconv.Itoa(r.Running), strconv.Itoa(r.Waiting),
					strconv.Itoa(r.Failed), strconv.Itoa(r.Changed), when(r.OldestDue), strconv.FormatBool(r.Paused))
			}
			if err := t.flush(); err != nil {
				return err
			}
			if q.Truncated {
				fprintf(e.out, "counted the first %d runs only\n", q.Scanned)
			}
			return nil
		})
	}
}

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

func nodesCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 0 {
			return usagef("nodes takes no arguments")
		}
		var out struct {
			Nodes []nodeJSON `json:"nodes"`
		}
		raw, err := e.api.get(ctx, "nodes", &out)
		ns := out.Nodes
		if err != nil {
			return err
		}
		return e.emit(raw, func() error {
			t := newTable(e.out, "NODE", "SEEN", "FLOWS")
			for _, n := range ns {
				var fl []string
				for _, k := range sortedFlowKeys(n.Flows) {
					fl = append(fl, fmt.Sprintf("%s%v", k, n.Flows[k]))
				}
				t.row(n.Node, when(n.Seen), dash(strings.Join(fl, " ")))
			}
			return t.flush()
		})
	}
}

// sortedFlowKeys is m's keys in order.
func sortedFlowKeys(m map[string][]int) []string { return sortedKeys(m) }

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

func healthCmd(*flag.FlagSet) func(context.Context, *env, []string) error {
	return func(ctx context.Context, e *env, args []string) error {
		if len(args) != 0 {
			return usagef("health takes no arguments")
		}
		var h healthJSON
		raw, err := e.api.get(ctx, "health", &h)
		if err != nil {
			return err
		}
		if err := e.emit(raw, func() error {
			fprintf(e.out, "ok: %v at %s\n", h.OK, when(h.At))
			if len(h.Stranded) > 0 {
				fprintln(e.out, "runs no node serves:")
				return printVersions(e, h.Stranded)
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
