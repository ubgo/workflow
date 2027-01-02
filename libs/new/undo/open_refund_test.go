package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// openRefund is an order whose Call of pay timed out, and which gave pay#0 back at noon with
// a call that failed one second later as fails says. Pay worked on and charged at charged.
func openRefund(charged time.Duration, fails func(*journal.Record)) (order, pay journal.View) {
	order, pay = ended("order"), ended("pay")
	charge := did("pay", "charge", "done", 1)
	charge.Started, charge.Ended = noon.Add(charged), noon.Add(charged+time.Second)
	pay.Records = append(pay.Records, charge)
	pay.Status, pay.LastPass = journal.RunDone, noon.Add(2*time.Minute)
	calls(&order, "pay", &pay, 1)
	call := &order.Records[0]
	call.Status, call.Definite, call.Output = journal.StatusFailed, false, nil
	call.Started, call.Ended = noon.Add(-time.Hour), noon.Add(-time.Second)
	refund := giveBack("order", "pay", "?", 2)
	refund.Ended = noon.Add(time.Second)
	fails(&refund)
	order.Records = append(order.Records, refund)
	order.LastPass = noon.Add(2 * time.Second)
	return order, pay
}

// The refund at noon failed one second later, and pay charged after that. Where the order
// only stopped to wait for the refund, it may have worked on and given that charge back:
// undo asks. A refund that is known to be over never saw it, and undo gives it back.
func TestARefundThatNobodyWaitedForMayHaveSeenALaterCharge(t *testing.T) {
	late := journal.SavedError{Msg: "no answer", Code: "timeout"}
	child := func(r *journal.Record) { r.Kind, r.Action = journal.KindCall, "back" }
	for name, c := range map[string]struct {
		charged time.Duration // after the refund was made
		fails   func(*journal.Record)
		asks    bool
	}{
		"charged before it was made": {-time.Minute, func(r *journal.Record) { r.Err = &journal.SavedError{Msg: "lost"} }, true},
		"a child that timed out":     {time.Minute, func(r *journal.Record) { child(r); r.Err = &late }, true},
		"a child that told its end": {time.Minute, func(r *journal.Record) {
			child(r)
			r.Err = &journal.SavedError{Msg: "failed", End: &journal.ChildEnd{Status: journal.RunFailed}}
		}, false},
		"an action that timed out": {time.Minute, func(r *journal.Record) { r.Err = &late }, true},
		"an action that timed out, and lost": {time.Minute, func(r *journal.Record) {
			r.Err, r.TryErrs = &journal.SavedError{Msg: "lost"}, []journal.SavedError{late}
		}, true},
		"an action whose answer was lost": {time.Minute, func(r *journal.Record) { r.Err = &journal.SavedError{Msg: "lost"} }, false},
		"done": {time.Minute, func(r *journal.Record) {
			r.Status, r.Definite, r.Output = journal.StatusDone, true, []byte(`"x"`)
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			order, pay := openRefund(c.charged, c.fails)
			store := views{runs: map[journal.RunID]journal.View{"order": order, "pay": pay}}
			p, err := undo.Plan(context.Background(), store, "order", actions(t, act{name: "charge", keyed: true, book: &book{}}))
			asks, does := []string{"pay#0/charge#0"}, []string(nil)
			if !c.asks {
				asks, does = nil, []string{"pay#0/charge#0"}
			}
			if got := asksAbout(t, err); !slices.Equal(got, asks) || !slices.Equal(keysOf(p), does) {
				t.Errorf("would undo %v and asks about %v, want %v and %v", keysOf(p), got, does, asks)
			}
		})
	}
}

// The child that gives something back, or one below it, is still at it: undo waits for it
// as for any other child, and does not give back beside it.
func TestUndoWaitsForARefundThatIsAtWork(t *testing.T) {
	for name, at := range map[string]string{"the child itself": "back", "a run below it": "bank", "all stopped": ""} {
		t.Run(name, func(t *testing.T) {
			order, pay, back, bank := ended("order"), ended("pay", did("pay", "charge", "done", 1)), ended("back"), ended("bank")
			calls(&order, "pay", &pay, 1)
			calls(&order, "back", &back, 2)
			calls(&back, "bank", &bank, 1)
			order.Records[1].Compensates = "pay#0"
			order.Records[1].Started = noon
			switch at {
			case "back":
				back.Status = journal.RunWaiting
			case "bank":
				bank.Status = journal.RunRunning
			}
			store := views{runs: map[journal.RunID]journal.View{"order": order, "pay": pay, "back": back, "bank": bank}}
			p, err := undo.Plan(context.Background(), store, "order", actions(t, act{name: "charge", keyed: true, book: &book{}}))
			if at == "" {
				if err != nil || len(p.Effects) != 0 || len(p.GivenBack) != 1 {
					t.Errorf("%+v, %v, want one effect that was given back", p, err)
				}
				return
			}
			if !errors.Is(err, undo.ErrNotStopped) || !strings.Contains(err.Error(), "child run "+at+" ") {
				t.Errorf("%+v, %v, want a refusal that names run %s", p, err, at)
			}
		})
	}
}

// An undo run gives something back, as a refund in a flow does. A reset of it with NextKey
// would send the refund a second time under a key that the provider never saw, and one that
// makes a done undo again would do it a second time once the provider forgot the key. The
// undo that Run begins again itself goes out under its old key.
func TestAnUndoRunIsHeldToWhatItGaveBack(t *testing.T) {
	for name, c := range map[string]struct {
		lost bool // the bank gave the money back, and its answer was lost
		next []string
		ok   bool
	}{
		"done":                         {},
		"done, NextKey":                {next: []string{"undo#0"}},
		"its answer was lost":          {lost: true, ok: true},
		"its answer was lost, NextKey": {lost: true, next: []string{"undo#0"}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, store := context.Background(), newStore()
			var keys []string
			charge := act{name: "charge", keyed: true, book: &book{}, keys: &keys}
			if c.lost {
				charge.undoFail = func() error {
					if len(keys) == 1 {
						return errors.New("the connection broke")
					}
					return nil
				}
			}
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
			if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
				t.Fatalf("setting: %v", err)
			}
			if _, err := undo.Run(ctx, store, "order-1", actions(t, charge)); (err != nil) != c.lost || len(keys) != 1 {
				t.Fatalf("setting: the first undo gave %v, and the bank was asked %d times", err, len(keys))
			}
			plan, err := undo.Plan(ctx, store, "order-1", actions(t, charge))
			if err != nil || len(plan.Effects) != 1 {
				t.Fatalf("setting: %+v, %v", plan, err)
			}
			id := plan.Effects[0].Undo.ID
			b, err := store.Begin(ctx, journal.BeginRequest{Run: id, Operator: true, Now: time.Now()})
			if err != nil {
				t.Fatalf("setting: %v", err)
			}
			_, err = store.Reset(ctx, id, b.Lease, journal.ResetRequest{From: "undo#0", NextKey: c.next, Now: time.Now()})
			if !c.ok {
				if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "undo#0") {
					t.Errorf("the reset gave %v, want a refusal that names undo#0", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("the reset was refused: %v", err)
			}
			if _, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil || len(keys) != 2 || keys[0] != keys[1] {
				t.Errorf("undone again: %v, under the keys %q, want twice the same", err, keys)
			}
		})
	}
}

// The code changed whether the action sends its key. Only tries that did something, or may
// have, make the effects impossible to count, and one that the flow gave back is settled.
func TestAChangedKeyIsAskedAboutOnlyWhereItMatters(t *testing.T) {
	first := func(status string, keyed bool) journal.Record {
		r := did("order", "charge", status, 1)
		r.Keyed = keyed
		return r
	}
	second := func(status string, keyed bool) journal.Record {
		r := first(status, keyed)
		r.Attempt, r.Seq = 2, 5
		return r
	}
	back := func(attempt int, seq int64) journal.Record {
		r := giveBack("order", "charge", "done", seq)
		r.Attempt, r.Request = attempt, r.Request+string(rune('0'+attempt))
		return r
	}
	for name, c := range map[string]struct {
		was, is []journal.Record
		asks    []string
		does    []string
		given   int
	}{
		"declined with its key, done without": {was: []journal.Record{first("no", true)}, is: []journal.Record{second("done", false)}, does: []string{"charge#0"}},
		"declined without a key, done with":   {was: []journal.Record{first("no", false)}, is: []journal.Record{second("done", true)}, does: []string{"charge#0"}},
		"two charges":                         {was: []journal.Record{first("done", true)}, is: []journal.Record{second("done", false)}, asks: []string{"a1/charge#0", "charge#0"}},
		"each given back":                     {was: []journal.Record{first("done", true), back(1, 2)}, is: []journal.Record{second("done", false), back(2, 6)}, given: 2},
		"the older one given back":            {was: []journal.Record{first("done", true), back(1, 2)}, is: []journal.Record{second("done", false)}, asks: []string{"charge#0"}},
	} {
		t.Run(name, func(t *testing.T) {
			order := ended("order", c.is...)
			order.Attempt = 2
			order.Past = []journal.Stretch{{Instance: "order", Generation: 1, Attempt: 1, Records: c.was}}
			store := views{runs: map[journal.RunID]journal.View{"order": order}}
			p, err := undo.Plan(context.Background(), store, "order", actions(t, act{name: "charge", keyed: true, book: &book{}}))
			got := asksAbout(t, err)
			slices.Sort(got)
			if !slices.Equal(got, c.asks) || !slices.Equal(keysOf(p), c.does) || err == nil && len(p.GivenBack) != c.given {
				t.Errorf("would undo %v, asks about %v and %d were given back, want %v, %v and %d", keysOf(p), got, len(p.GivenBack), c.does, c.asks, c.given)
			}
		})
	}
}

// A charge with no key was tried twice. Whether the first try may have acted is what the
// record says: one that ended on a no, or before anything was sent, did not.
func TestAnEarlierTryIsAskedAboutWhenItMayHaveActed(t *testing.T) {
	for name, unsure := range map[string]bool{"it said no": false, "nobody knows": true} {
		charge := did("order", "charge", "done", 1)
		charge.Keyed, charge.Unsure, charge.Tries, charge.TryErrs = false, unsure, 2, []journal.SavedError{{Msg: "first"}}
		store := views{runs: map[journal.RunID]journal.View{"order": ended("order", charge)}}
		p, err := undo.Plan(context.Background(), store, "order", actions(t, act{name: "charge", book: &book{}}))
		if got := asksAbout(t, err); (len(got) == 1) != unsure || (len(p.Effects) == 1) == unsure {
			t.Errorf("%s: would undo %v and asks about %v", name, keysOf(p), got)
		}
	}
}
