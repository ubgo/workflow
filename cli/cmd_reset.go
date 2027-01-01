package cli

import (
	"context"
	"flag"
	"io"
	"net/url"
	"strings"
)

// resetCmd starts a run again from a call, or with --preview shows what that
// would do. Without --from it lists the calls that a failed run may begin at.
func resetCmd(fs *flag.FlagSet) runFunc {
	from := fs.String("from", "", "the call to start again from: a call key such as charge#0, ~start or ~body. Without it, the calls that a failed run may begin at are listed, and nothing changes")
	var next repeatedFlag
	fs.Var(&next, "next-key", "a call that runs again takes a new key, repeatable")
	keepDone := fs.Bool("keep-done", false, "for each call or spawn made again, keep each unchanged child that ended done")
	drop := fs.Bool("drop-signals", false, "leave the signals that waits at or after --from took as taken in the old attempt (without it they are kept again, in their first order)")
	seen := fs.String("seen", "", "the mark that --preview printed: the reset is refused (409) when what it showed has changed since")
	preview := fs.Bool("preview", false, "show what would run again, and the mark for --seen; change nothing")
	fs.BoolVar(preview, "dry-run", false, "the same as --preview")
	return func(ctx context.Context, inv *invocation, args []string) error {
		if *from == "" {
			if *seen != "" {
				return usagef("reset needs --from (a call key, ~start or ~body), the one that was previewed")
			}
			_, err := getAndPrint(ctx, inv, runPath(args[0], "reset-points"), func(inv *invocation, p resetPointsJSON) error {
				return printResetPoints(inv, args[0], p)
			})
			return err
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
			_, err := getAndPrint(ctx, inv, withQuery(runPath(args[0], "reset-plan"), q), printResetPlan)
			return err
		}
		if *seen == "" {
			return usagef("reset needs --seen: a reset can do something a second time, so look first with --preview, which prints it")
		}
		body := map[string]any{"from": *from, "keepDone": *keepDone, "dropSignals": *drop, "seen": *seen}
		if len(next) > 0 {
			body["nextKey"] = next
		}
		return postAndPrintRun(ctx, inv, runPath(args[0], "reset"), body, "reset")
	}
}

// printResetPoints writes at which calls a run may begin again, the best first, and the command
// that previews the first.
func printResetPoints(inv *invocation, run string, p resetPointsJSON) error {
	if len(p.Points) == 0 {
		fprintf(inv.stdout, "no call and no child of this run failed for good, or the run is not failed. "+
			"When its code failed, correct that and use resume. To do a part of it again, name the call with --from\n")
		return nil
	}
	t := newTable(inv.stdout, "FROM", "KEEP DONE", "WHY")
	for _, at := range p.Points {
		keep, why := "-", at.Why
		if at.KeepDone {
			keep = "yes"
		}
		if at.IsGuess {
			why = "a guess: " + why
		}
		t.row(at.From, keep, why)
	}
	if err := t.flush(); err != nil {
		return err
	}
	keep := ""
	if p.Points[0].KeepDone {
		keep = " --keep-done"
	}
	fprintf(inv.stdout, "nothing was changed. Look at the first: workflow reset %s --from %s%s --preview\n", run, p.Points[0].From, keep)
	return nil
}

// printResetPlan writes a reset preview.
func printResetPlan(inv *invocation, p resetPlanJSON) error {
	fprintf(inv.stdout, "reset from %s, attempt %d\n", p.From, p.Attempt)
	fprintf(inv.stdout, "to do just this: the same command with --seen %s instead of --preview\n", p.Mark)
	first := min(p.Running, len(p.Notes)) // what still runs is said above the table
	for _, n := range p.Notes[:first] {
		fprintf(inv.stdout, "still running: %s\n", n)
	}
	if n := p.Running - first; n > 0 {
		fprintf(inv.stdout, "still running: %d of its children, which you may not see. What they do with no key until they have stopped may be done a second time, "+
			"and nobody is asked: ask someone who may see them to cancel them, or wait until they end, and look again\n", n)
	}
	t := newTable(inv.stdout, "RUNS AGAIN", "KIND", "WAS", "NEW KEY", "NOTE")
	for _, c := range p.Again {
		var note []string
		if len(c.DependsOn) > 0 {
			note = append(note, "depends on "+strings.Join(c.DependsOn, ","))
		}
		if len(c.EqualTo) > 0 {
			note = append(note, "equal to "+strings.Join(c.EqualTo, ","))
		}
		if c.RaisesKey {
			note = append(note, "another key than before")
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
	for _, n := range p.Notes[first:] {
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
