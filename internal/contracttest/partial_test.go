package contracttest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// Flows whose last call is refused for good, after they did what their name says.
var (
	refusedAlone = workflow.Define("refused", func(ctx workflow.Ctx, _ int) (int, error) { return refuse(ctx) })

	paidThenRefused = workflow.Define("paid", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := act(ctx, "charge", nil); err != nil {
			return 0, err
		}
		return refuse(ctx)
	})
	paidBackThenRefused = workflow.Define("paid-back", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := act(ctx, "charge", nil); err != nil {
			return 0, err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := act(workflow.Compensating(ctx, paid), "refund", nil); err != nil {
			return 0, err
		}
		return refuse(ctx)
	})
)

func act(ctx workflow.Ctx, id string, err error, opts ...workflow.CallOption) (int, error) {
	return workflow.Run(ctx, id, func(context.Context) (int, error) { return 1, err }, opts...)
}

func refuse(ctx workflow.Ctx) (int, error) { return act(ctx, "ship", workflow.Permanent(errDeclined)) }

// A run whose last call was refused for good tells its caller that nothing was done
// only when that is true of all it did, in every generation and in the runs below it.
// Whoever pays another way on IsPermanent would pay twice.
func TestARefusalSpeaksForTheWholeRun(t *testing.T) {
	var pages workflow.Flow[int, int]
	pages = workflow.Define("pages", func(ctx workflow.Ctx, page int) (int, error) {
		if page == 0 {
			if _, err := act(ctx, "charge", nil); err != nil {
				return 0, err
			}
			return 0, pages.ContinueAsNew(ctx, 1)
		}
		return refuse(ctx)
	})
	after := func(name string, before func(ctx workflow.Ctx) error) workflow.Flow[int, int] {
		return workflow.Define(name, func(ctx workflow.Ctx, _ int) (int, error) {
			if err := before(ctx); err != nil {
				return 0, err
			}
			return refuse(ctx)
		})
	}
	over := func(name string, below workflow.Flow[int, int]) workflow.Flow[int, int] {
		return workflow.Define(name, func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "below", below, 0) })
	}
	// Each ends done. The caller hears of one charge, and gives that back.
	changedCard := workflow.Define("changed-card", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := act(ctx, "card-a", nil); err != nil {
			return 0, err
		}
		paid, _ := workflow.LastCall(ctx)
		_, _ = act(workflow.Compensating(ctx, paid), "refund-a", workflow.Permanent(errors.New("too late")))
		return act(ctx, "card-b", nil)
	})
	cards := func(name string, n int) workflow.Flow[int, int] {
		return workflow.Define(name, func(ctx workflow.Ctx, _ int) (int, error) {
			for i := range n {
				if _, err := act(ctx, fmt.Sprint("card-", i), nil); err != nil {
					return 0, err
				}
				paid, _ := workflow.LastCall(ctx)
				if _, err := act(workflow.Compensating(ctx, paid), fmt.Sprint("refund-", i), workflow.Permanent(errors.New("too late"))); err == nil {
					return 0, fmt.Errorf("the refund of card %d was not refused", i)
				}
			}
			return 0, nil
		})
	}
	paidBack := workflow.Define("paid-back-done", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := act(ctx, "charge", nil); err != nil {
			return 0, err
		}
		paid, _ := workflow.LastCall(ctx)
		return act(workflow.Compensating(ctx, paid), "refund", nil)
	})
	spawning := func(name string, below workflow.Flow[int, int]) workflow.Flow[int, int] {
		return workflow.Define(name, func(ctx workflow.Ctx, _ int) (int, error) {
			g, err := workflow.Spawn(ctx, "each", below, []int{1, 2})
			if err != nil {
				return 0, err
			}
			_, err = workflow.Wait(ctx, "all", g.Done())
			return 0, err
		})
	}
	refunds := func(name string, below workflow.Flow[int, int]) workflow.Flow[int, int] {
		return after(name, func(ctx workflow.Ctx) error {
			_, _ = workflow.Call(ctx, "below", below, 0)
			paid, _ := workflow.LastCall(ctx)
			_, err := act(workflow.Compensating(ctx, paid), "refund", nil)
			return err
		})
	}
	for name, c := range map[string]struct {
		flow workflow.Flow[int, int]
		left string // what the text says is left; "": the error is permanent
	}{
		"nothing but the refusal": {refusedAlone, ""},
		"a charge":                {paidThenRefused, "not given back: charge#0"},
		"a charge given back":     {paidBackThenRefused, ""},
		"a charge nobody knows of": {after("unknown", func(ctx workflow.Ctx) error {
			_, _ = act(ctx, "charge", errors.New("no reply"))
			return nil
		}), "not given back: charge#0 (nobody knows whether it was done)"},
		"a look": {after("look", func(ctx workflow.Ctx) error {
			_, err := act(ctx, "look", nil, workflow.ReadOnly())
			return err
		}), ""},
		"five things": {after("five", func(ctx workflow.Ctx) error {
			for _, id := range []string{"a", "b", "c", "d", "e"} {
				if _, err := act(ctx, id, nil); err != nil {
					return err
				}
			}
			return nil
		}), " and 2 more"},
		"a charge in the generation before": {pages, "not given back: g1/charge#0"},
		"detached children that charged": {after("spawns-paid", func(ctx workflow.Ctx) error {
			_, err := workflow.Spawn(ctx, "mail", paidThenRefused, []int{1}, workflow.Detach())
			return err
		}), "not given back: mail#0"},
		"detached children that ended and left nothing": {after("spawns-refused", func(ctx workflow.Ctx) error {
			_, err := workflow.Spawn(ctx, "mail", refusedAlone, []int{1}, workflow.Detach())
			return err
		}), ""},
		"a Spawn of no items": {after("spawns-none", func(ctx workflow.Ctx) error {
			g, err := workflow.Spawn(ctx, "mail", paidThenRefused, []int{})
			if err != nil {
				return err
			}
			_, err = workflow.Wait(ctx, "all", g.Done())
			return err
		}), ""},
		"a child that charged":          {over("over-paid", paidThenRefused), "not given back: charge#0"},
		"a child that gave all back":    {over("over-paid-back", paidBackThenRefused), ""},
		"a child that only was refused": {over("over-refused", refusedAlone), ""},
		"a child that charged, and a refusal of its own": {after("goes-on", func(ctx workflow.Ctx) error {
			_, _ = workflow.Call(ctx, "below", paidThenRefused, 0)
			return nil
		}), "not given back: below#0"},
		"a child that charged, which this run gave back": {after("gives-back", func(ctx workflow.Ctx) error {
			_, _ = workflow.Call(ctx, "below", paidThenRefused, 0)
			below, _ := workflow.LastCall(ctx)
			_, err := act(workflow.Compensating(ctx, below), "refund", nil)
			return err
		}), ""},
		"a done child, given back":                            {refunds("back-done", paidBack), ""},
		"a done child that left more than it told":            {refunds("back-told", changedCard), "not given back: below#0/card-a#0 (it may have been given back)"},
		"a child of a done child that left more than it told": {refunds("back-deep", over("over-changed", changedCard)), "not given back: below#0/below#0/card-a#0 (it may have been given back)"},
		"children of a done child, given back":                {refunds("back-each", spawning("each-paid-back", paidBack)), ""},
		"children of a done child that left more than they told": {refunds("back-each-told", spawning("each-changed", changedCard)),
			"not given back: below#0/each#0/6b86b273ff34fce1#0/card-a#0 (it may have been given back), below#0/each#0/d4735e3a265e16ee#0/card-a#0 (it may have been given back)"},
		"a done child that left more than it names": {refunds("back-many", cards("five-cards", 5)),
			"not given back: below#0/card-0#0 (it may have been given back), below#0/card-1#0 (it may have been given back), below#0/card-2#0 (it may have been given back) and 2 more"},
		"a child of a done child that left more than it names":   {refunds("back-many-deep", over("over-many", cards("deep-cards", 5))), " and 2 more"},
		"children of a done child that left more than they name": {refunds("back-each-many", spawning("each-many", cards("each-cards", 4))), " and 5 more"},
		"a done child that gave its own work back": {after("nothing-to-do", func(ctx workflow.Ctx) error {
			_, err := workflow.Call(ctx, "below", paidBack, 0)
			return err
		}), ""},
	} {
		t.Run(name, func(t *testing.T) {
			codes := workflow.NewErrorCodes().MustRegister("pay/declined", errDeclined)
			check := func(who string, err error, permanent bool) {
				t.Helper()
				if !errors.Is(err, errDeclined) || workflow.IsPermanent(err) != permanent || !strings.Contains(err.Error(), c.left) {
					t.Errorf("%s: %v; declined %v, permanent %v, want %v; want it declined, and to say %q",
						who, err, errors.Is(err, errDeclined), workflow.IsPermanent(err), permanent, c.left)
				}
			}
			starts := 0
			parent := workflow.Define("parent", func(ctx workflow.Ctx, _ int) (int, error) {
				_, err := workflow.Call(ctx, "child", c.flow, 0)
				check("the parent", err, c.left == "")
				if serr := workflow.Sleep(ctx, "nap", time.Second); serr != nil { // the next pass reads the saved error
					return 0, serr
				}
				_, err = workflow.Run(ctx, "starts-one", func(context.Context) (int, error) {
					starts++
					return workflow.RunInline(context.Background(), c.flow, 0, workflow.WithErrors(codes))
				}, workflow.Retry(workflow.RetryPolicy{Attempts: 3}))
				check("an action that ran it", err, false) // it never said that it did nothing itself
				return 0, nil
			})
			_, err := workflow.RunInline(bg, c.flow, 0, workflow.WithErrors(codes))
			check("RunInline", err, c.left == "")
			if _, err := workflow.RunInline(bg, parent, 0, workflow.WithErrors(codes), workflow.Clock(clock.NewFake(startOf2026))); err != nil {
				t.Fatal(err)
			}
			if starts != 1 {
				t.Errorf("the action started the run %d times, want once", starts)
			}
		})
	}
}

// A flow that joins the errors of two children hears that not all of it was refused, on
// every pass, and so does its caller.
func TestARefusalBesideAChildThatWasPaid(t *testing.T) {
	lost := workflow.Define("lost", func(ctx workflow.Ctx, _ int) (int, error) { return act(ctx, "charge", errors.New("no reply")) })
	for name, first := range map[string]workflow.Flow[int, int]{"paid": paidThenRefused, "lost": lost} {
		t.Run(name, func(t *testing.T) {
			passes := 0
			both := workflow.Define("both", func(ctx workflow.Ctx, _ int) (int, error) {
				passes++
				_, a := workflow.Call(ctx, "first", first, 0)
				_, b := workflow.Call(ctx, "second", refusedAlone, 0)
				if err := workflow.Sleep(ctx, "nap", time.Second); err != nil {
					return 0, err
				}
				if !workflow.IsPermanent(b) || workflow.IsPermanent(errors.Join(a, b)) || workflow.IsPermanent(errors.Join(b, a)) {
					t.Errorf("pass %d: %v and %v count as one refusal", passes, a, b)
				}
				return 0, errors.Join(b, a)
			})
			_, err := workflow.RunInline(bg, both, 0, workflow.Clock(clock.NewFake(startOf2026)))
			if err == nil || workflow.IsPermanent(err) || passes < 2 {
				t.Errorf("after %d passes: %v, permanent %v", passes, err, workflow.IsPermanent(err))
			}
		})
	}
}

// A run that is cancelled while it fails for good keeps why it failed, and what stands
// is said there too.
func TestARefusalOfACancelledRun(t *testing.T) {
	st := journal.NewMemoryJournal()
	fl := workflow.Define("cancelled", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := act(ctx, "charge", nil); err != nil {
			return 0, err
		}
		_, err := refuse(ctx)
		if _, cerr := st.Cancel(bg, "r", time.Now(), false); cerr != nil { // an operator, just before the pass ends
			t.Error(cerr)
		}
		return 0, err
	})
	_, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"))
	if !errors.Is(err, workflow.ErrCancelled) || workflow.IsPermanent(err) || !strings.Contains(err.Error(), "not given back: charge#0") {
		t.Errorf("%v: cancelled %v, permanent %v", err, errors.Is(err, workflow.ErrCancelled), workflow.IsPermanent(err))
	}
}

// A child left five payments that it could not give back. The caller is reset, and the child
// runs again and sends each under its old key: they are still five, and the error counts
// them once.
func TestWhatAChildLeftIsCountedOnce(t *testing.T) {
	pay := keyedAct("card", func(_ context.Context, in int) (int, error) { return in, nil })
	back := keyedAct("bank", func(context.Context, int) (int, error) { return 0, workflow.Permanent(errors.New("too late")) })
	attempt, began := 1, 0
	five := workflow.Define("five", func(ctx workflow.Ctx, _ int) (int, error) {
		began++
		for i := range 5 {
			if _, err := workflow.Do(ctx, "card", pay, i); err != nil {
				return 0, err
			}
			paid, _ := workflow.LastCall(ctx)
			if _, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", back, i); err == nil {
				t.Errorf("setting: the refund of card %d was not refused", i)
			}
		}
		return 0, nil
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := workflow.Call(ctx, "below", five, 0); err != nil {
			return 0, err
		}
		if attempt == 1 {
			return 0, errors.New("no courier today")
		}
		below, _ := workflow.LastCall(ctx)
		if _, err := act(workflow.Compensating(ctx, below), "refund", nil); err != nil {
			return 0, err
		}
		return refuse(ctx)
	})
	st := journal.NewMemoryJournal()
	run := func(opts ...workflow.InlineOption) error {
		_, err := workflow.RunInline(bg, order, 0, append(opts, workflow.Store(st), workflow.RunIDOf("r"))...)
		return err
	}
	if err := run(); err == nil {
		t.Fatal("setting: the first attempt has to fail")
	}
	attempt = 2
	err := run(workflow.ResetFrom("below#0"))
	if began != 2 {
		t.Fatalf("setting: the child began %d times, want 2: %v", began, err)
	}
	if want := "not given back: below#0/card#0 (it may have been given back), below#0/card#1 (it may have been given back), below#0/card#2 (it may have been given back) and 2 more"; err == nil || !strings.HasSuffix(err.Error(), want) {
		t.Errorf("the run ended with %v, want %q at the end", err, want)
	}
}
