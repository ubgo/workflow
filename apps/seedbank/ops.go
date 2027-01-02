package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// host is the engine with the histories of its runs.
func (a *App) host() history.Host { return history.Of(a.eng) }

// runsOf lists all runs of a flow ("": any) with these labels and statuses.
func (a *App) runsOf(ctx context.Context, flow string, labels map[string]string, statuses ...workflow.RunStatus) ([]backend.RunRow, error) {
	page, err := a.eng.Query(ctx, backend.RunQuery{Flow: flow, Labels: labels, Statuses: statuses})
	return page.Runs, err
}

// labelsOf are the labels of all runs of one lot or one sale.
func (a *App) labelsOf(kind, name string) (map[string]string, error) {
	switch kind {
	case "lot", "offer":
		return map[string]string{lotLabel: name}, nil
	case "sale":
		return map[string]string{saleLabel: name}, nil
	}
	return nil, fmt.Errorf("%q is no lot, offer or sale", kind)
}

// tops are the runs of a thing that no other run called: those an operator acts on.
func (a *App) tops(ctx context.Context, kind, name string) ([]backend.RunRow, error) {
	labels, err := a.labelsOf(kind, name)
	if err != nil {
		return nil, err
	}
	rows, err := a.runsOf(ctx, "", labels)
	var out []backend.RunRow
	for _, r := range rows {
		if r.Parent == nil {
			out = append(out, r)
		}
	}
	return out, err
}

// show prints what a lot or a sale did, what stands and what was given back. It prints no
// input and no result, since those may hold names and accounts.
func (a *App) show(ctx context.Context, w io.Writer, kind, name string) error {
	rows, err := a.tops(ctx, kind, name)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return fmt.Errorf("no %s has the name %s", kind, name)
	}
	groups := map[string]bool{name: true}
	for _, r := range rows {
		groups[string(r.ID)] = true
		info, err := a.eng.Info(ctx, workflow.RunRef{ID: r.ID})
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "%s %s: %s %s%s\n", r.Flow, r.ID, r.Status, info.WaitingFor, lastError(r))
		if err := a.showCalls(ctx, w, r); err != nil {
			return err
		}
		if err := a.showStanding(ctx, w, r); err != nil {
			return err
		}
	}
	for group := range groups {
		moves, err := a.bank.Moves(ctx, group)
		if err != nil {
			return err
		}
		for _, m := range moves {
			fmt.Fprintf(w, "  bank %s %-5s %-20s %7d cents, %s", m.ID, m.Kind, m.Party, m.Cents, m.State)
			if m.Kind != "back" {
				fmt.Fprintf(w, ", %d not given back", m.Left)
			}
			fmt.Fprintln(w)
		}
	}
	return nil
}

func lastError(r backend.RunRow) string {
	if r.Err == nil {
		return ""
	}
	return ", " + r.Err.Msg
}

func (a *App) showCalls(ctx context.Context, w io.Writer, r backend.RunRow) error {
	views, err := history.All(ctx, a.eng.Backend(), workflow.RunRef{ID: r.ID})
	if err != nil {
		return err
	}
	for i := len(views) - 1; i >= 0; i-- { // the oldest generation first
		for _, c := range views[i].Records {
			if c.Kind == journal.KindSignal || c.OnlyLooks() {
				continue
			}
			what := c.Action
			if strings.Contains(what, "~") {
				what = string(c.Kind)
			}
			fmt.Fprintf(w, "  g%d %s %-22s %-16s %s", views[i].Generation, c.Started.Format(time.DateTime), c.Key, what, c.Status)
			if c.Err != nil {
				fmt.Fprintf(w, " (%s)", c.Err.Msg)
			}
			fmt.Fprintln(w)
		}
	}
	return nil
}

// showStanding says what money of a run stands. Only package undo knows what undo.Run gave
// back, and it answers only for a run that has stopped. For one at work the journal answers.
func (a *App) showStanding(ctx context.Context, w io.Writer, r backend.RunRow) error {
	plan, err := undo.Plan(ctx, a.inline(), r.ID, a.undoActions())
	var open *undo.NotCoveredError
	if errors.As(err, &open) && len(open.Keys) > 0 {
		// Some calls have no undo, and of some nobody knows what became: name the payments
		// among them, and plan the rest.
		unknown := open.Keys
		if plan, err = undo.Plan(ctx, a.inline(), r.ID, a.undoActions(), undo.Skip(unknown...)); err == nil {
			for _, key := range unknown {
				if strings.Contains(key, "take#") || strings.Contains(key, "pay#") || strings.Contains(key, "give-back#") {
					fmt.Fprintf(w, "  nobody knows, or a person dealt with it: %s\n", key)
				}
			}
		}
	}
	if err == nil {
		for _, e := range plan.Effects {
			state := "stands"
			if e.Undone {
				state = "was given back"
			}
			fmt.Fprintf(w, "  %s: %s %s\n", state, e.Action, e.Key)
		}
		for _, g := range plan.GivenBack {
			fmt.Fprintf(w, "  was given back by the flow: %s\n", g.Key)
		}
		return nil
	}
	if !errors.Is(err, undo.ErrNotStopped) && !errors.Is(err, undo.ErrNotCovered) {
		return err
	}
	return journal.Standings(a.read(ctx), r.ID, func(s journal.Standing) error {
		switch {
		case s.Live && s.Path != "":
			fmt.Fprintf(w, "  still at work: %s\n", s.Path)
		case strings.HasPrefix(s.Record.Action, "bank.") && !s.Reached:
			state := "stands"
			if !s.Done {
				state = "nobody knows whether it stands"
			}
			fmt.Fprintf(w, "  %s: %s %s/%s\n", state, s.Record.Action, s.Path, s.Record.Key)
		}
		return nil
	})
}

func (a *App) read(ctx context.Context) journal.ReadRun {
	return func(id journal.RunID) (journal.View, error) { return a.store.View(ctx, id) }
}

// mending is one way to repair one run, found from its history.
type mending struct {
	Run    backend.RunRow
	Resume bool // the code was at fault: go on with all that is saved
	Req    journal.ResetRequest
	Plan   journal.ResetPlan
}

// planMend finds the runs of a thing that stopped, and the place to begin again from.
func (a *App) planMend(ctx context.Context, kind, name string) ([]mending, error) {
	rows, err := a.tops(ctx, kind, name)
	if err != nil {
		return nil, err
	}
	var out []mending
	for _, r := range rows {
		if r.Status != workflow.StatusFailed && r.Status != workflow.StatusChanged {
			continue
		}
		m := mending{Run: r, Resume: true}
		if r.Status == workflow.StatusFailed {
			from, err := a.mendFrom(ctx, r)
			if err != nil {
				return nil, err
			}
			if from != "" {
				m.Resume, m.Req = false, journal.ResetRequest{From: from, KeepDone: true}
				if m.Plan, err = a.eng.PlanReset(ctx, workflow.RunRef{ID: r.ID}, m.Req); err != nil {
					return nil, err
				}
				m.Req.Seen = m.Plan.Mark
			}
		}
		out = append(out, m)
	}
	return out, nil
}

// mendFrom is the call to begin again from, "" when the flow's own code failed. The flows of
// this app return the error of a call as it is, and an error of their own only for children
// that failed. So an error that came from a call is mended at Anchor, and any other at the
// first Spawn with a failed child.
func (a *App) mendFrom(ctx context.Context, r backend.RunRow) (string, error) {
	view, err := history.Read(ctx, a.eng.Backend(), workflow.RunRef{ID: r.ID})
	if err != nil {
		return "", err
	}
	if view.Err != nil && view.Err.Call != "" {
		return view.Anchor, nil
	}
	failed := map[string]bool{}
	for _, c := range view.Children {
		row, err := a.eng.Get(ctx, workflow.RunRef{ID: c.Run})
		if err != nil {
			return "", err
		}
		if row.Status == workflow.StatusFailed {
			failed[c.Record] = true
		}
	}
	for _, c := range view.Records { // in the order they were made
		if failed[c.Key] {
			return c.Key, nil
		}
	}
	return "", nil
}

// mend shows what it would do, and does it when yes is set. What changed in between is
// refused, so nobody gets another mending than the one that was shown.
func (a *App) mend(ctx context.Context, w io.Writer, kind, name string, yes bool) error {
	all, err := a.planMend(ctx, kind, name)
	if err != nil {
		return err
	}
	if len(all) == 0 {
		fmt.Fprintln(w, "nothing to mend")
	}
	for _, m := range all {
		ref := workflow.RunRef{ID: m.Run.ID}
		fmt.Fprintf(w, "%s %s failed%s\n", m.Run.Flow, m.Run.ID, lastError(m.Run))
		if m.Resume {
			fmt.Fprintln(w, "  goes on where it stopped, with everything that is saved")
		} else {
			fmt.Fprintf(w, "  begins again at %s, and keeps %d calls\n", m.Req.From, len(m.Plan.Kept))
			for _, c := range m.Plan.Again {
				fmt.Fprintf(w, "  again: %s", c.Key)
				if c.NoKey {
					fmt.Fprint(w, " (nothing keeps it from being done twice)")
				}
				fmt.Fprintln(w)
			}
			for _, n := range append(m.Plan.Notes, m.Plan.Unknown...) {
				fmt.Fprintln(w, "  note:", n)
			}
			if m.Plan.StillRunning > 0 {
				fmt.Fprintln(w, "  some of it still works: wait until it has ended, and ask again")
				continue
			}
		}
		if !yes {
			continue
		}
		if m.Resume {
			err = a.eng.Resume(ctx, ref)
		} else {
			err = a.eng.Reset(ctx, ref, m.Req)
		}
		if err != nil {
			return err
		}
		fmt.Fprintln(w, "  done: it is at work again")
	}
	return nil
}

// asker asks the operator a question with yes or no.
type asker func(question string) bool

// undoSale takes a whole sale back and frees its name. It stops the sale first, asks about
// each payment of which nobody knows whether money moved, and can be called again after
// anything that went wrong.
func (a *App) undoSale(ctx context.Context, w io.Writer, name string, ask asker) error {
	ref, state, _, err := a.saleRun(ctx, name)
	if err != nil {
		return err
	}
	if state == saleUndone {
		fmt.Fprintln(w, "the sale is undone already")
		return nil
	}
	if !ask(fmt.Sprintf("stop the sale %s and give everything back?", name)) {
		return nil
	}
	if _, err := a.db.ExecContext(ctx, `UPDATE sales SET state = ? WHERE name = ? AND run = ?`, saleUndoing, name, ref.ID); err != nil {
		return err
	}
	if err := a.eng.Cancel(ctx, ref); err != nil && !errors.Is(err, workflow.ErrRunEnded) {
		return err
	}
	plan, skip, err := a.planUndo(ctx, w, ref.ID, ask)
	if err != nil {
		return err
	}
	for _, e := range plan.Effects {
		if e.Stuck != "" {
			return fmt.Errorf("%s: %s", e.Key, e.Stuck)
		}
	}
	res, err := undo.Run(ctx, a.inline(), ref.ID, a.undoActions(), undo.Skip(skip...), undo.Seen(plan.Mark))
	fmt.Fprintf(w, "%d payments are undone\n", len(res.Undone))
	if err != nil {
		return err
	}
	if err := a.undoUnknown(ctx, w, string(ref.ID), ask); err != nil {
		return err
	}
	_, err = a.db.ExecContext(ctx, `UPDATE sales SET state = ? WHERE name = ? AND run = ?`, saleUndone, name, ref.ID)
	return err
}

// planUndo plans until the runs have stopped and every unknown payment was asked about.
func (a *App) planUndo(ctx context.Context, w io.Writer, run workflow.RunID, ask asker) (undo.Preview, []string, error) {
	var skip []string
	for try := 0; ; {
		plan, err := undo.Plan(ctx, a.inline(), run, a.undoActions(), undo.Skip(skip...))
		var open *undo.NotCoveredError
		switch {
		case err == nil:
			return plan, skip, nil
		case errors.Is(err, undo.ErrNotStopped) && try < 100: // a payment that was on its way ends first
			try++
			time.Sleep(100 * time.Millisecond)
		case errors.As(err, &open) && len(open.Keys) > 0:
			for _, key := range open.Keys {
				if !ask(fmt.Sprintf("nobody knows whether %s moved money. The books of the bank are looked through at the end. Go on?", key)) {
					return plan, nil, err
				}
				skip = append(skip, key)
			}
		default:
			return plan, nil, err
		}
	}
}

// undoUnknown looks in the bank's books for money that the flow never heard of, and gives it
// back after a yes. Everything the flow knew of is back by now.
func (a *App) undoUnknown(ctx context.Context, w io.Writer, group string, ask asker) error {
	moves, err := a.bank.Moves(ctx, group)
	if err != nil {
		return err
	}
	for _, m := range moves {
		if m.Kind == "back" || m.Left == 0 {
			continue
		}
		if !ask(fmt.Sprintf("the bank has %s: %s %d cents, buyer %s. Give it back?", m.ID, m.Kind, m.Left, m.Party)) {
			return fmt.Errorf("%s still stands", m.ID)
		}
		if _, err := a.bank.send(ctx, request{Key: "undo/" + m.ID, Kind: "back", Of: m.ID, Group: group, Party: m.Party}); err != nil {
			return err
		}
		fmt.Fprintf(w, "%s is given back\n", m.ID)
	}
	return nil
}

// decide answers the question of a fee that was refused three times.
func (a *App) decide(ctx context.Context, lot string, d Decision) error {
	runs, err := a.runsOf(ctx, a.fee.Name(), map[string]string{lotLabel: lot}, workflow.StatusWaiting)
	if err != nil {
		return err
	}
	for _, r := range runs {
		ask := 0
		info, err := a.eng.Info(ctx, workflow.RunRef{ID: r.ID})
		if err != nil {
			return err
		}
		if ask = question(info.Progress, "fee_question"); ask == 0 {
			continue
		}
		d.Ask = ask
		return workflow.Send(ctx, a.eng, workflow.RunRef{ID: r.ID}, decided, d, workflow.DeliveryID(fmt.Sprint("decision-", ask)))
	}
	return fmt.Errorf("no fee of %s waits for a decision", lot)
}
