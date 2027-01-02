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

// runPath is the path of one run, escaped.
func runPath(id string, rest ...string) string {
	p := "runs/" + url.PathEscape(id)
	for _, r := range rest {
		p += "/" + r
	}
	return p
}

// withQuery is path with q after it, when there is any.
func withQuery(path string, q url.Values) string {
	if len(q) == 0 {
		return path
	}
	return path + "?" + q.Encode()
}

// listCmd lists the runs the API has at path.
func listCmd(path string, withStatus bool) flagsFunc {
	return func(fs *flag.FlagSet) runFunc {
		var f filter
		f.register(fs, withStatus)
		after := fs.String("after", "", "start the page after this cursor (the previous page's next, as given)")
		return func(ctx context.Context, inv *invocation, _ []string) error {
			if err := f.check(); err != nil {
				return err
			}
			q := f.query()
			if *after != "" {
				q.Set("after", *after)
			}
			_, err := getAndPrint(ctx, inv, withQuery(path, q), printRuns)
			return err
		}
	}
}

func printRuns(inv *invocation, page pageJSON) error {
	t := newTable(inv.stdout, "RUN", "FLOW", "STATUS", "PIN", "ATTEMPT", "DUE", "ERROR")
	for _, r := range page.Runs {
		t.row(r.ID, r.Flow, r.Status, strconv.Itoa(r.Pin), strconv.Itoa(r.Attempt), formatTime(r.DueAt), r.Error.text())
	}
	if err := t.flush(); err != nil {
		return err
	}
	printDamaged(inv, page.Damaged)
	if page.Next != "" {
		fprintf(inv.stdout, "more: --after %s\n", page.Next)
	}
	return nil
}

// printDamaged says how many runs of an answer cannot be read. Over several pages
// it may count one twice (admin.Page).
func printDamaged(inv *invocation, n int) {
	if n > 0 {
		fprintf(inv.stdout, "runs that cannot be read: %d (the server's log names them)\n", n)
	}
}

// inspectCmd shows one run and a page of its calls.
func inspectCmd(fs *flag.FlagSet) runFunc {
	from := fs.Int("calls-from", 0, "show the calls from this index (the previous page's more: line)")
	limit := fs.Int("calls-limit", 0, "show at most this many calls (the server caps it)")
	return func(ctx context.Context, inv *invocation, args []string) error {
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
		_, err := getAndPrint(ctx, inv, withQuery(runPath(args[0]), q), printDetail)
		return err
	}
}

// printFullLimit writes who holds the full limit a run waits for.
func printFullLimit(inv *invocation, d detailJSON) error {
	if d.Limit == nil {
		return nil
	}
	fprintf(inv.stdout, "\nfull limit %s: %s\n", d.Limit.Key, d.Limit.Summary)
	if d.Limit.Hidden > 0 {
		fprintf(inv.stdout, "holders you may not see: %d\n", d.Limit.Hidden)
	}
	if len(d.Limit.Holders) == 0 {
		return nil
	}
	t := newTable(inv.stdout, "HELD BY", "FLOW", "STATUS", "WAITS FOR CHILD")
	for _, h := range d.Limit.Holders {
		t.row(h.Run, h.Flow, h.Status, orDash(h.Child))
	}
	return t.flush()
}

// printWaits writes, for each signal the run waits for, the command that answers this very
// wait. An answer that comes when the run has gone on is refused.
func printWaits(inv *invocation, d detailJSON) {
	if len(d.Waits) > 0 {
		fprintln(inv.stdout)
	}
	for _, w := range d.Waits {
		fprintf(inv.stdout, "to answer %s: workflow send %s %s JSON --delivery-id '%s'\n", w.Key, d.ID, w.Signal, w.AnswerID)
	}
}

// printDetail writes a run's facts, its error and advice, then its calls.
func printDetail(inv *invocation, d detailJSON) error {
	kv := newTable(inv.stdout)
	kv.row("run", d.ID)
	kv.row("flow", d.Flow)
	kv.row("status", d.Status)
	if d.BodyUnknown {
		kv.row("its work", "may have happened")
	}
	if d.UndoBegan {
		kv.row("undo", "one began: calls that show as done may have been given back since (undo.Plan tells)")
	}
	kv.row("pin", strconv.Itoa(d.Pin))
	kv.row("attempt", strconv.Itoa(d.Attempt))
	kv.row("queue", orDash(d.Queue))
	kv.row("key", orDash(d.Key))
	kv.row("waiting for", orDash(d.WaitingFor))
	kv.row("parent", orDash(d.Parent))
	if d.ChangedBy != "" {
		kv.row("changed by", d.ChangedBy)
	}
	kv.row("created", formatTime(d.Created))
	kv.row("ended", formatTime(d.Ended))
	for _, k := range sortedKeys(d.Labels) {
		kv.row("label "+k, d.Labels[k])
	}
	if err := kv.flush(); err != nil {
		return err
	}
	if d.Error != nil {
		fprintf(inv.stdout, "\nerror (%s): %s\n", orDash(d.Error.Code), d.Error.text())
	}
	if d.Advice != nil {
		fprintf(inv.stdout, "\nwhat to do: %s\n", d.Advice.Summary)
		for i, s := range d.Advice.Steps {
			note := ""
			if !s.Supported {
				note = " (this backend cannot)"
			}
			fprintf(inv.stdout, "  %d. %s%s\n     %s\n", i+1, s.Title, note, s.Detail)
		}
	}
	if err := printFullLimit(inv, d); err != nil {
		return err
	}
	if d.CancelWait != nil {
		fprintf(inv.stdout, "\nasked to cancel: %s\n", d.CancelWait.Summary)
	}
	printWaits(inv, d)
	if !d.History {
		fprintf(inv.stdout, "\ncalls: the backend does not show history\n")
		return nil
	}
	fprintln(inv.stdout)
	t := newTable(inv.stdout, "CALL", "KIND", "STATUS", "TRIES", "ENDED", "ERROR")
	for _, c := range d.Calls {
		t.row(c.Key, c.kind(), c.outcome(), strconv.Itoa(c.Tries), formatTime(c.Ended), c.Error.text())
	}
	if err := t.flush(); err != nil {
		return err
	}
	if d.CallsNext > 0 || d.CallsFrom > 0 {
		fprintf(inv.stdout, "calls %d to %d of %d\n", d.CallsFrom+1, d.CallsFrom+len(d.Calls), d.CallsTotal)
	}
	if d.CallsNext > 0 {
		fprintf(inv.stdout, "more calls: --calls-from %d\n", d.CallsNext)
	}
	printNotShown(inv, d)
	return nil
}

// printNotShown says what else belongs to the run: a charge of an older attempt or generation,
// or of a child, is in no line above, and may stand all the same. Nor is a refund that a run
// above made of what this one did.
func printNotShown(inv *invocation, d detailJSON) {
	var parts []string
	for _, p := range []struct {
		n         int
		one, many string
	}{{d.PastTotal, "older attempt or generation", "older attempts or generations"}, {d.ChildrenTotal, "child run", "child runs"}} {
		switch {
		case p.n == 1:
			parts = append(parts, "1 "+p.one)
		case p.n > 1:
			parts = append(parts, fmt.Sprintf("%d %s", p.n, p.many))
		}
	}
	if d.Parent != "" {
		fprintln(inv.stdout, "not shown: what the runs above did. One of them may have given back what this run did: undo.Plan of the topmost run tells")
	}
	if len(parts) > 0 {
		fprintf(inv.stdout, "not shown: the calls of %s. What they did may still stand: undo.Plan tells\n", strings.Join(parts, " and "))
	}
}

// changeRunsCmd is the command op, cancel or resume: one run by id, or --all
// over a filter.
func changeRunsCmd(op string) flagsFunc {
	return func(fs *flag.FlagSet) runFunc {
		var f filter
		f.register(fs, true)
		all := fs.Bool("all", false, "act on every run the filter matches")
		dry := fs.Bool("dry-run", false, "with --all: count the runs, change nothing")
		return func(ctx context.Context, inv *invocation, args []string) error {
			return changeRuns(ctx, inv, op, args, &f, *all, *dry)
		}
	}
}

// changeRuns runs op on one run, or on every run a filter matches.
func changeRuns(ctx context.Context, inv *invocation, op string, args []string, f *filter, all, dry bool) error {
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
		b, err := changeAllMatching(ctx, inv, op, f.body(dry))
		if err != nil {
			return err
		}
		raw, err := json.Marshal(b)
		if err != nil {
			return err
		}
		if err := inv.printAnswer(raw, func() error {
			if b.DryRun {
				fprintf(inv.stdout, "dry run: %d runs match, nothing changed\n", b.Matched)
			} else {
				fprintf(inv.stdout, "%d matched, %d changed, %d failed\n", b.Matched, b.Changed, b.Failed)
			}
			printDamaged(inv, b.Damaged)
			if b.Next != "" {
				fprintf(inv.stdout, "more runs may match: --limit %d stopped here\n", f.limit)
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
	return postAndPrintRun(ctx, inv, runPath(args[0], op), nil, op)
}

// changeAllMatching sends body until the server has no more runs to go on with, or
// body.Limit runs matched (0: no limit), and returns the sum. An error after
// the first request says what was changed before it.
func changeAllMatching(ctx context.Context, inv *invocation, op string, body bulkBody) (bulkJSON, error) {
	left := body.Limit
	var sum bulkJSON
	for {
		var b bulkJSON
		if _, err := inv.api.do(ctx, http.MethodPost, "runs/"+op, body, &b); err != nil {
			if sum.Changed > 0 {
				err = fmt.Errorf("after %d runs were changed: %w", sum.Changed, err)
			}
			return sum, err
		}
		sum.Matched, sum.Changed, sum.Failed = sum.Matched+b.Matched, sum.Changed+b.Changed, sum.Failed+b.Failed
		sum.DryRun, sum.Next, sum.Damaged = b.DryRun, b.Next, sum.Damaged+b.Damaged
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

// postAndPrintRun posts body and prints the run the server answers with.
func postAndPrintRun(ctx context.Context, inv *invocation, path string, body any, what string) error {
	var d changeJSON
	raw, err := inv.api.do(ctx, http.MethodPost, path, body, &d)
	if err != nil {
		return err
	}
	return inv.printAnswer(raw, func() error {
		if d.Run != nil {
			fprintf(inv.stdout, "%s: %s is %s\n", what, d.Run.ID, d.Run.Status)
			return nil
		}
		fprintf(inv.stdout, "%s: ok\n", what)
		return nil
	})
}

func moveCmd(*flag.FlagSet) runFunc {
	return func(ctx context.Context, inv *invocation, args []string) error {
		v, err := strconv.Atoi(args[1])
		if err != nil || v < 1 {
			return usagef("move: version %q is not a version number", args[1])
		}
		return postAndPrintRun(ctx, inv, runPath(args[0], "move"), map[string]int{"version": v}, "move")
	}
}

func sendCmd(fs *flag.FlagSet) runFunc {
	id := fs.String("delivery-id", "", "an id that makes a repeated send a no-op; the one inspect prints for a wait answers that wait only, and is refused once the run has gone on")
	return func(ctx context.Context, inv *invocation, args []string) error {
		if !json.Valid([]byte(args[2])) {
			return usagef("send: the value is not JSON (quote a string: '\"text\"')")
		}
		body := map[string]any{"signal": args[1], "value": json.RawMessage(args[2])}
		if *id != "" {
			body["deliveryId"] = *id
		}
		return postAndPrintRun(ctx, inv, runPath(args[0], "send"), body, "send")
	}
}

func pruneCmd(fs *flag.FlagSet) runFunc {
	before := fs.String("before", "", "forget runs that ended before this RFC 3339 time")
	limit := fs.Int("limit", 1000, "at most this many runs")
	return func(ctx context.Context, inv *invocation, _ []string) error {
		t, err := time.Parse(time.RFC3339, *before)
		if err != nil {
			return usagef("prune needs --before as an RFC 3339 time such as 2026-10-14T09:00:00Z")
		}
		var out struct {
			Pruned int `json:"pruned"`
		}
		raw, err := inv.api.do(ctx, http.MethodPost, "runs/prune", map[string]any{"before": t, "limit": *limit}, &out)
		if err != nil {
			return err
		}
		return inv.printAnswer(raw, func() error { fprintf(inv.stdout, "pruned %d runs\n", out.Pruned); return nil })
	}
}
