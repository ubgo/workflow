package contracttest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// purse is a bank that several branches ask at once. It takes, gives back and undoes by part.
type purse struct {
	name string
	says func(part string) error // nil: it does it

	mu   sync.Mutex
	done []string
}

func (p *purse) Name() string { return p.name }
func (*purse) Keyed() bool    { return true }
func (*purse) CanUndo() bool  { return true }

func (p *purse) Run(_ context.Context, part string) (string, error) { return part, p.ask(part) }
func (p *purse) Undo(_ context.Context, part, _ string) error       { return p.ask("undo " + part) }

func (p *purse) ask(what string) error {
	if p.says != nil {
		if err := p.says(what); err != nil {
			return err
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.done = append(p.done, what)
	return nil
}

func (p *purse) did() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Sorted(slices.Values(p.done))
}

var tripParts = []string{"a", "b", "c"}

// tripOff pays three parts and gives them back, each in a branch or one after another. begin is
// called in each branch before its refund.
func tripOff(charge, refund *purse, inBranches bool, begin func(part string), opts ...workflow.CallOption) workflow.Flow[int, string] {
	return workflow.Define("trip", func(ctx workflow.Ctx, _ int) (string, error) {
		paid := map[string]workflow.CallRef{}
		for _, part := range tripParts {
			if _, err := workflow.Do(ctx, "charge-"+part, charge, part); err != nil {
				return "", err
			}
			paid[part], _ = workflow.LastCall(ctx)
		}
		back := func(ctx workflow.Ctx, part string) (string, error) {
			return workflow.Do(workflow.Compensating(ctx, paid[part]), "refund-"+part, refund, part, opts...)
		}
		var failed error
		if !inBranches {
			for _, part := range tripParts {
				_, err := back(ctx, part)
				failed = errors.Join(failed, err)
			}
			return "off", failed
		}
		var all []*workflow.Future[string]
		for _, part := range tripParts {
			all = append(all, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
				begin(part)
				return back(ctx, part)
			}))
		}
		for _, b := range all {
			_, err := b.Get(ctx)
			failed = errors.Join(failed, err)
		}
		return "off", failed
	})
}

// A refund with no answer is tried again for days. In branches it delays no other; in a loop all
// that come after it wait for it, as the doc of Compensating says.
func TestARefundThatIsTriedAgainDelaysNoOtherInABranch(t *testing.T) {
	patient := workflow.Retry(workflow.RetryPolicy{Initial: time.Hour, Max: 6 * time.Hour, Until: 30 * 24 * time.Hour})
	for inBranches, want := range map[bool]map[string]time.Duration{
		true:  {"a": 49 * time.Hour, "b": 0, "c": 0},
		false: {"a": 49 * time.Hour, "b": 49 * time.Hour, "c": 49 * time.Hour},
	} {
		clk := clock.NewFake(startOf2026)
		var mu sync.Mutex
		after := map[string]time.Duration{}
		refund := &purse{name: "refund", says: func(part string) error {
			now := clk.Now().Sub(startOf2026)
			if part == "a" && now < 48*time.Hour {
				return errors.New("no answer")
			}
			mu.Lock()
			defer mu.Unlock()
			after[part] = now
			return nil
		}}
		out, err := workflow.RunInline(bg, tripOff(&purse{name: "charge"}, refund, inBranches, func(string) {}, patient), 1, workflow.Clock(clk))
		if out != "off" || err != nil || fmt.Sprint(after) != fmt.Sprint(want) {
			t.Errorf("in branches %v: %q, %v; paid back after %v, want %v", inBranches, out, err, after, want)
		}
	}
}

// One of three refunds in branches is refused. Whether a reset may ask it again hangs on which of
// them was made first, so it is chance. undo.Run gives back what is left in both orders.
func TestAfterARefusedRefundInABranch(t *testing.T) {
	for _, refusedFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("the refused one is first: %v", refusedFirst), func(t *testing.T) {
			firstSaved := make(chan struct{})
			closing := sync.OnceFunc(func() { close(firstSaved) })
			var mu sync.Mutex
			backs := map[string]bool{}
			saved := workflow.Observe(func(o workflow.Observed) {
				part, isRefund := strings.CutPrefix(o.Record.Key, "refund-")
				if !isRefund || o.Record.Status != journal.StatusDone && o.Record.Status != journal.StatusFailed {
					return
				}
				mu.Lock()
				defer mu.Unlock()
				backs[part] = true
				if refusedFirst && backs["a#0"] || !refusedFirst && backs["b#0"] && backs["c#0"] {
					closing()
				}
			})
			begin := func(part string) {
				if (part == "a") != refusedFirst {
					<-firstSaved
				}
			}
			refused := true
			charge := &purse{name: "charge"}
			refund := &purse{name: "refund", says: func(part string) error {
				if refused && part == "a" {
					return workflow.Permanent(errors.New("the account is empty"))
				}
				return nil
			}}
			st := journal.NewMemoryJournal()
			run := func(opts ...workflow.InlineOption) error {
				_, err := workflow.RunInline(bg, tripOff(charge, refund, true, begin), 1, append(opts, workflow.Store(st), workflow.RunIDOf("r"), saved)...)
				return err
			}
			if err := run(); err == nil || !strings.Contains(err.Error(), "the account is empty") || !slices.Equal(refund.did(), []string{"b", "c"}) {
				t.Fatalf("%v; given back: %v", err, refund.did())
			}
			action, _ := undo.Undoable(charge)
			plan, err := undo.Plan(bg, st, "r", []undo.Action{action})
			if err != nil || len(plan.Effects) != 1 || plan.Effects[0].Key != "charge-a#0" || len(plan.GivenBack) != 2 {
				t.Fatalf("the plan: %+v, %v", plan, err)
			}
			refused = false
			err = run(workflow.ResetFrom("refund-a#0"))
			var forward *journal.ForwardError
			if refusedFirst != errors.As(err, &forward) || !refusedFirst && err != nil {
				t.Fatalf("the reset: %v", err)
			}
			if !refusedFirst {
				if !slices.Equal(refund.did(), tripParts) {
					t.Fatalf("given back: %v, want each once", refund.did())
				}
				return
			}
			res, err := undo.Run(bg, st, "r", []undo.Action{action})
			if err != nil || !slices.Equal(res.Undone, []string{"charge-a#0"}) || !slices.Equal(charge.did(), []string{"a", "b", "c", "undo a"}) {
				t.Fatalf("undo: %+v, %v; the bank did %v", res, err, charge.did())
			}
		})
	}
}

// undo.Run stops at an undo that fails. Skip lets it go on with the others, and a later call
// without the Skip does the rest.
func TestUndoGoesOnBesideAProviderThatIsDown(t *testing.T) {
	down := true
	charge := &purse{name: "charge", says: func(what string) error {
		if down && what == "undo c" {
			return errors.New("no answer")
		}
		return nil
	}}
	fl := workflow.Define("trip", func(ctx workflow.Ctx, _ int) (int, error) {
		for _, part := range tripParts {
			if _, err := workflow.Do(ctx, "charge-"+part, charge, part); err != nil {
				return 0, err
			}
		}
		return 1, nil
	})
	st := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	action, _ := undo.Undoable(charge)
	for _, step := range []struct {
		opts   []undo.Option
		up     bool
		fails  bool
		undone []string
	}{
		{fails: true},
		{opts: []undo.Option{undo.Skip("charge-c#0")}, undone: []string{"charge-b#0", "charge-a#0"}},
		{up: true, undone: []string{"charge-c#0", "charge-b#0", "charge-a#0"}},
	} {
		down = !step.up
		res, err := undo.Run(bg, st, "r", []undo.Action{action}, step.opts...)
		if (err != nil) != step.fails || !slices.Equal(res.Undone, step.undone) {
			t.Fatalf("undone %v, %v; want %v", res.Undone, err, step.undone)
		}
	}
	if want := []string{"a", "b", "c", "undo a", "undo b", "undo c"}; !slices.Equal(charge.did(), want) {
		t.Fatalf("the bank did %v, want %v", charge.did(), want)
	}
}
