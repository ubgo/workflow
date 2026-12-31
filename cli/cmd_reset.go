package cli

import (
	"context"
	"flag"
	"io"
	"net/url"
	"strings"
)

// multiList is a repeated flag's values.
func multiList(m repeatedFlag) []string { return append([]string(nil), m...) }

func resetCmd(fs *flag.FlagSet) func(context.Context, *invocation, []string) error {
	from := fs.String("from", "", "the call to start again from: a call key such as charge#0, ~start or ~body")
	var next repeatedFlag
	fs.Var(&next, "next-key", "a call that runs again takes a new key, repeatable")
	keepDone := fs.Bool("keep-done", false, "for each call or spawn made again, keep each unchanged child that ended done")
	drop := fs.Bool("drop-signals", false, "leave the signals that waits at or after --from took as taken in the old attempt (without it they are kept again, in their first order)")
	attempt := fs.Int("attempt", 0, "refuse the reset (409) unless the run is still at this attempt, as its preview showed")
	generation := fs.Int("generation", 0, "refuse the reset (409) unless the run is still at this generation, as its preview showed")
	preview := fs.Bool("preview", false, "show what would run again; change nothing")
	fs.BoolVar(preview, "dry-run", false, "the same as --preview")
	return func(ctx context.Context, inv *invocation, args []string) error {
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
			var p resetPlanJSON
			raw, err := inv.api.get(ctx, runPath(args[0], "reset-plan")+"?"+q.Encode(), &p)
			if err != nil {
				return err
			}
			return inv.printAnswer(raw, func() error { return printResetPlan(inv, p) })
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
		return postAndPrintRun(ctx, inv, runPath(args[0], "reset"), body, "reset")
	}
}

// printResetPlan writes a reset preview.
func printResetPlan(inv *invocation, p resetPlanJSON) error {
	fprintf(inv.stdout, "reset from %s, attempt %d\n", p.From, p.Attempt)
	fprintf(inv.stdout, "the run is at attempt %d, generation %d: pass --attempt %d --generation %d to the reset to refuse it if the run moves on\n",
		p.Run.Attempt, p.Run.Generation, p.Run.Attempt, p.Run.Generation)
	t := newTable(inv.stdout, "RUNS AGAIN", "KIND", "WAS", "NEW KEY", "NOTE")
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
		t.row(c.Key, c.Kind, c.Status, orDash(c.NewKey), orDash(strings.Join(note, "; ")))
	}
	if err := t.flush(); err != nil {
		return err
	}
	if len(p.Kept) > 0 {
		fprintf(inv.stdout, "kept: %s\n", strings.Join(p.Kept, ", "))
	}
	for _, n := range p.Notes {
		fprintf(inv.stdout, "note: %s\n", n)
	}
	if p.NotesHidden > 0 {
		fprintf(inv.stdout, "note: %d more to know before this reset is about runs you may not see: ask someone who may\n", p.NotesHidden)
	}
	printEffects(inv.stdout, p.Effects, p.Hidden)
	if len(p.Unknown) > 0 {
		fprintf(inv.stdout, "unknown outcome (older attempts): %s\n", strings.Join(p.Unknown, ", "))
	}
	if len(p.Raises) > 0 {
		fprintf(inv.stdout, "decline count raised for: %s\n", strings.Join(p.Raises, ", "))
	}
	return nil
}

// printEffects writes what a run did, one line each.
func printEffects(w io.Writer, es []effectJSON, hidden int) {
	for _, x := range es {
		fprintf(w, "did: %s\n", x)
	}
	if hidden > 0 {
		fprintf(w, "did: %d more, in runs you may not see\n", hidden)
	}
}

// printForward writes a refusal's whole list, one line each.
func printForward(w io.Writer, f *forwardJSON) {
	for _, s := range f.Why {
		fprintf(w, "in the way: %s\n", s)
	}
	printEffects(w, f.Effects, f.Hidden)
	for _, s := range f.Ways {
		fprintf(w, "way on: %s\n", s)
	}
}
