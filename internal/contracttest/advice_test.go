package contracttest

import (
	"context"
	"errors"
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

// The tests here play two pieces of advice of the docs together, where each is right and both are
// wrong. They hold what the docs say of the pair, so a change of the library that makes the pair
// work turns one red, and the docs can say so.

// shortMemory is a bank that knows a key for a day, as many do. The reply to its first charge is lost.
type shortMemory struct {
	clk   clock.Clock
	keys  map[string]time.Time
	ids   map[string]string
	took  []string
	back  []string
	loses bool
}

func (*shortMemory) Name() string  { return "charge" }
func (*shortMemory) Keyed() bool   { return true }
func (*shortMemory) CanUndo() bool { return true }

func (b *shortMemory) Run(ctx context.Context, _ string) (string, error) {
	key, _ := workflow.CallKey(ctx)
	if at, ok := b.keys[key]; ok && b.clk.Now().Sub(at) < 24*time.Hour {
		return b.ids[key], nil
	}
	id := "ch_" + string(rune('1'+len(b.took)))
	b.took, b.keys[key], b.ids[key] = append(b.took, id), b.clk.Now(), id
	if b.loses {
		b.loses = false
		return "", errors.New("the reply is lost")
	}
	return id, nil
}

func (b *shortMemory) Undo(_ context.Context, _, id string) error {
	b.back = append(b.back, id)
	return nil
}

// "Reset an unknown charge, and it asks again under its old key" is right while the bank knows the
// key. Later it charges again, and undo, which takes all tries under one key for one charge, gives
// back the newest alone.
func TestAResetAfterTheKeyIsForgottenChargesAgain(t *testing.T) {
	for _, c := range []struct {
		later time.Duration
		took  []string
	}{{time.Hour, []string{"ch_1"}}, {72 * time.Hour, []string{"ch_1", "ch_2"}}} {
		clk := clock.NewFake(startOf2026)
		bank := &shortMemory{clk: clk, keys: map[string]time.Time{}, ids: map[string]string{}, loses: true}
		fl := workflow.Define("order", func(ctx workflow.Ctx, o string) (string, error) { return workflow.Do(ctx, "charge", bank, o) })
		st := journal.NewMemoryJournal()
		run := func(opts ...workflow.InlineOption) error {
			_, err := workflow.RunInline(bg, fl, "o", append(opts, workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(clk))...)
			return err
		}
		if err := run(); err == nil {
			t.Fatal("the first reply has to be lost")
		}
		clk.Advance(c.later)
		if err := run(workflow.ResetFrom("charge#0")); err != nil {
			t.Fatal(err)
		}
		action, _ := undo.Undoable(bank)
		if _, err := undo.Run(bg, st, "r", []undo.Action{action}); err != nil {
			t.Fatal(err)
		}
		if last := c.took[len(c.took)-1]; !slices.Equal(bank.took, c.took) || !slices.Equal(bank.back, []string{last}) {
			t.Errorf("a reset after %v: the bank took %v and gave back %v", c.later, bank.took, bank.back)
		}
	}
}

// A Timeout of the whole run comes while a refund is between two tries. The run ends cancelled, so
// nobody tries the refund again and no reset is taken. undo.Run gives it back, once a person has
// said what became of the refund.
func TestATimeoutOfTheRunEndsItInTheMiddleOfARefund(t *testing.T) {
	clk := clock.NewFake(startOf2026)
	charge := &purse{name: "charge"}
	refund := &purse{name: "refund", says: func(string) error { return errors.New("the bank is down") }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, o string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		_, err := workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, o,
			workflow.Retry(workflow.RetryPolicy{Initial: time.Hour, Max: 6 * time.Hour, Until: 30 * 24 * time.Hour}))
		return "", err
	}, workflow.Timeout(24*time.Hour))
	st := journal.NewMemoryJournal()
	run := func(opts ...workflow.InlineOption) error {
		_, err := workflow.RunInline(bg, fl, "o", append(opts, workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(clk))...)
		return err
	}
	if err := run(); !errors.Is(err, workflow.ErrTimeout) || !errors.Is(err, workflow.ErrCancelled) {
		t.Fatalf("after a day: %v", err)
	}
	if err := run(workflow.ResetFrom("refund#0")); err == nil {
		t.Error("a cancelled run was reset")
	}
	action, _ := undo.Undoable(charge)
	plan, err := undo.Plan(bg, st, "r", []undo.Action{action})
	if !errors.Is(err, undo.ErrNotCovered) || len(plan.NotCovered) == 0 {
		t.Errorf("the plan: %+v, %v; want a question for a person", plan, err)
	}
	if len(refund.did()) != 0 || !slices.Equal(charge.did(), []string{"o"}) {
		t.Errorf("the bank did %v and %v", charge.did(), refund.did())
	}
}

// A branch is free of the others in its first try. Its next one comes in the next pass, which waits
// for all calls that still run. So a bank that hangs holds up the next tries of the others, unless
// its call has a Timeout.
func TestABankThatHangsHoldsTheNextTryOfAnotherBranch(t *testing.T) {
	for _, limited := range []bool{true, false} {
		var mu sync.Mutex
		tries, served := 0, make(chan struct{})
		given := make(chan struct{})
		hangs := func(ctx context.Context) (string, error) {
			select {
			case <-served:
				return "back", nil
			case <-given:
				return "back", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		loses := func(context.Context) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			if tries++; tries == 1 {
				return "", errors.New("the reply is lost")
			}
			close(served)
			return "back", nil
		}
		patient := workflow.Retry(workflow.RetryPolicy{Initial: 5 * time.Millisecond, Max: 5 * time.Millisecond, Until: time.Minute})
		opts := []workflow.CallOption{patient}
		if limited {
			opts = append(opts, workflow.Timeout(50*time.Millisecond))
		}
		fl := workflow.Define("trip", func(ctx workflow.Ctx, _ int) (int, error) {
			a := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return workflow.Run(ctx, "ferry", hangs, opts...) })
			b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return workflow.Run(ctx, "hotel", loses, opts...) })
			_, err := a.Get(ctx)
			_, err2 := b.Get(ctx)
			return 1, errors.Join(err, err2)
		})
		ended := make(chan error, 1)
		go func() {
			_, err := workflow.RunInline(bg, fl, 1)
			ended <- err
		}()
		if limited {
			if err := <-ended; err != nil {
				t.Errorf("with a Timeout: %v", err)
			}
			continue
		}
		select {
		case <-served:
			t.Error("the hotel was asked again beside a bank that hangs: the docs of Go and Compensating may promise more now")
		case <-time.After(300 * time.Millisecond):
		}
		close(given)
		if err := <-ended; err != nil {
			t.Errorf("once the bank answers: %v", err)
		}
	}
}

// An Until that is the rest of a time may be computed, and may be over. Then the policy is refused
// and the run stops at once: the body cannot give back what it took before. So it asks first.
func TestAComputedUntilThatIsOverStopsTheRun(t *testing.T) {
	for _, asksFirst := range []bool{false, true} {
		charge, refund := &purse{name: "charge"}, &purse{name: "refund"}
		fl := workflow.Define("order", func(ctx workflow.Ctx, rest time.Duration) (string, error) {
			if _, err := workflow.Do(ctx, "charge", charge, "o"); err != nil {
				return "", err
			}
			err := errors.New("the half hour is over")
			if rest > 0 || !asksFirst {
				_, err = workflow.Do(ctx, "book", &purse{name: "book"}, "o", workflow.Retry(workflow.RetryPolicy{Initial: time.Second, Until: rest}))
			}
			if err != nil {
				_, back := workflow.Do(ctx, "refund", refund, "o")
				return "", errors.Join(err, back)
			}
			return "booked", nil
		})
		_, err := workflow.RunInline(bg, fl, -time.Minute)
		if errors.Is(err, workflow.ErrMisuse) == asksFirst || (len(refund.did()) == 1) != asksFirst {
			t.Errorf("asks first %v: %v; given back %v", asksFirst, err, refund.did())
		}
	}
}

// "Each child undoes its own work" is for a child that fails. One that its parent gave up is
// cancelled, and no line of it runs any more.
func TestAChildThatIsGivenUpUndoesNothing(t *testing.T) {
	for _, givenUp := range []bool{false, true} {
		clk := clock.NewFake(startOf2026)
		charge, refund := &purse{name: "charge"}, &purse{name: "refund"}
		answer := workflow.NewSignal[string]("answer")
		child := workflow.Define("part", func(ctx workflow.Ctx, o string) (string, error) {
			if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
				return "", err
			}
			paid, _ := workflow.LastCall(ctx)
			_, err := workflow.Wait(ctx, "answer", answer, workflow.Timeout(2*time.Hour))
			if err != nil {
				_, back := workflow.Do(workflow.Compensating(ctx, paid), "refund", refund, o)
				return "", errors.Join(err, back)
			}
			return "sold", nil
		}, workflow.Accepts(answer))
		limit := 3 * time.Hour
		if givenUp {
			limit = time.Hour
		}
		parent := workflow.Define("order", func(ctx workflow.Ctx, o string) (string, error) {
			return workflow.Call(ctx, "part", child, o, workflow.Timeout(limit))
		})
		_, err := workflow.RunInline(bg, parent, "o", workflow.Clock(clk), workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r"),
			workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return nil, workflow.ErrWaiting }))
		if err == nil || (len(refund.did()) == 0) != givenUp {
			t.Errorf("given up %v: %v; taken %v, given back %v", givenUp, err, charge.did(), refund.did())
		}
		if givenUp && strings.Contains(err.Error(), "given back") {
			t.Errorf("the error says that it is back: %v", err)
		}
	}
}
