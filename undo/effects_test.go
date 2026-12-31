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

func TestUndoRefusesAnUnknownOutcome(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	label := act{name: "label", book: b, fail: func(string) error { return errors.New("timed out") }}
	declined := act{name: "card", book: b, fail: func(string) error { return workflow.Permanent(errors.New("declined")) }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "label", label, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the label did not fail")
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge, label))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "label#0") || !strings.Contains(err.Error(), "may have happened") {
		t.Fatalf("unknown label: %v", err)
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge, label), undo.Skip("label#0")); err != nil {
		t.Fatal(err)
	}

	// A definite no did not happen: nothing to refuse over.
	fl2 := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "card", declined, in)
	})
	if _, err := workflow.RunInline(ctx, fl2, "p1", workflow.Store(store), workflow.RunIDOf("pay-1")); err == nil {
		t.Fatal("the card was not declined")
	}
	if res, err := undo.Run(ctx, store, "pay-1", actions(t, charge)); err != nil || !slices.Equal(res.Undone, []string{"charge#0"}) {
		t.Fatalf("declined: %v %v", res, err)
	}
}

// A reset runs a call again: a keyed one under the same key is one effect, an
// unkeyed one is two.
func TestUndoCountsByKey(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	failing := true
	charge := act{name: "charge", keyed: true, book: b}
	mail := act{name: "mail", book: b}
	ship := act{name: "ship", book: b, fail: func(string) error {
		if failing {
			return workflow.Permanent(errors.New("no carrier"))
		}
		return nil
	}}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", mail, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail")
	}
	failing = false
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1"), workflow.ResetFrom(journal.FromStart)); err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail, ship))
	if err != nil {
		t.Fatal(err)
	}
	count := map[string]int{}
	for _, u := range b.list() {
		name, _, _ := strings.Cut(u, ":")
		count[name]++
	}
	if count["charge"] != 1 || count["mail"] != 2 || count["ship"] != 1 {
		t.Fatalf("undone %v (%v): want one charge, two mails, one ship", b.list(), res.Undone)
	}
	if res.Undone[0] != "ship#0" || res.Undone[len(res.Undone)-1] != "a1/mail#0" {
		t.Fatalf("order %v: newest first", res.Undone)
	}
}

// Read-only calls need no undo.
func TestUndoNeedsNoUndoForAReadOnlyCall(t *testing.T) {
	ctx := context.Background()
	fl := workflow.Define("probe", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "read", readOnly{}, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "x", workflow.Store(store), workflow.RunIDOf("probe-1")); err != nil {
		t.Fatal(err)
	}
	if res, err := undo.Run(ctx, store, "probe-1", nil); err != nil || len(res.Undone) != 0 {
		t.Fatalf("%v %v", res, err)
	}
}

// A call with no effect (a rate-limit take) needs no undo, even when it ran
// beside an effect that has one.
func TestUndoNeedsNoUndoForANoEffectCall(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	fl := workflow.Define("probe", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "wait", noEffect{}, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "charge", charge, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "x", workflow.Store(store), workflow.RunIDOf("probe-2")); err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "probe-2", actions(t, charge))
	if err != nil || len(res.Undone) != 1 {
		t.Fatalf("undo of a run with a no-effect call: %v %v", res, err)
	}
}

// An operator's NextKey leaves no trace in the records: a success and an
// unknown try of one request can then sit under two keys, so undo refuses
// rather than let the success cover the try.
func TestUndoRefusesATryANextKeyMayHaveHidden(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	timeout := false
	charge := act{name: "charge", keyed: true, book: b, fail: func(string) error {
		if timeout {
			return errors.New("timed out")
		}
		return nil
	}}
	ship := act{name: "ship", fail: func(string) error { return workflow.Permanent(errors.New("no carrier")) }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail")
	}
	lease, err := store.Begin(ctx, journal.BeginRequest{Run: "order-1", Operator: true, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Reset(ctx, "order-1", lease.Lease, journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}, Now: time.Now()}); err != nil {
		t.Fatal(err)
	}
	timeout = true
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("charge did not time out")
	}
	_, err = undo.Run(ctx, store, "order-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "charge#0") {
		t.Fatalf("a try under a key nobody can tell: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v", b.list())
	}
	// The design's recovery: the caller checked the unknown try by hand, so
	// the one success left is undone.
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge), undo.Skip("charge#0"))
	if err != nil || !slices.Equal(res.Undone, []string{"a1/charge#0"}) || len(b.list()) != 1 {
		t.Fatalf("the unknown try skipped: %v %v, book %v", res, err, b.list())
	}
}

// An action that became keyed between two tries: its effects cannot be
// counted, so undo refuses.
func TestUndoRefusesAnActionWhoseKeyingChanged(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	keyed := false
	charge := act{name: "charge", keyedBy: &keyed, book: b}
	ship := act{name: "ship", fail: func(string) error { return workflow.Permanent(errors.New("no carrier")) }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail")
	}
	operatorReset(t, store, "order-1", journal.ResetRequest{From: "charge#0"})
	keyed = true
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail again")
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge), undo.Skip("ship#0", "a1/ship#0"))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "keyed in some tries") || len(b.list()) != 0 {
		t.Fatalf("mixed keying: %v, book %v", err, b.list())
	}
}

// Two successes whose keys cannot be told are refused each by its own name:
// a Skip of one leaves the other refused, never passed over.
func TestUndoRefusesEachTryWhoseKeyCannotBeTold(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	ship := act{name: "ship", fail: func(string) error { return workflow.Permanent(errors.New("no carrier")) }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail")
	}
	operatorReset(t, store, "order-1", journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}})
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail again")
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "a1/charge#0 (") || !strings.Contains(err.Error(), " charge#0 (") {
		t.Fatalf("both charges: %v", err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge), undo.Skip("a1/charge#0"))
	if !errors.Is(err, undo.ErrNotCovered) || strings.Contains(err.Error(), "a1/charge#0") || !strings.Contains(err.Error(), "charge#0") || len(b.list()) != 0 {
		t.Fatalf("one skipped: %v %v, book %v", res, err, b.list())
	}
}

// A keyed effect undone once is not undone again when a reset runs its call
// again under the same key: the provider gave back the same charge.
func TestUndoUndoesAKeyedEffectOnceAcrossResets(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	ship := act{name: "ship", fail: func(string) error { return workflow.Permanent(errors.New("no carrier")) }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail")
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil || len(b.list()) != 1 {
		t.Fatalf("first undo: %v, book %v", err, b.list())
	}
	operatorReset(t, store, "order-1", journal.ResetRequest{From: "charge#0"})
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail again")
	}
	if res, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil || len(b.list()) != 1 {
		t.Fatalf("after a reset under the same key: %v %v, book %v: want one refund", res, err, b.list())
	}
}

// A try of an action that is not keyed may have made an effect before it
// failed: the success after it does not cover it, so undo refuses.
func TestUndoRefusesARetriedCallThatIsNotKeyed(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	tries := 0
	mail := act{name: "mail", book: b, fail: func(string) error {
		if tries++; tries == 1 {
			return errors.New("timed out")
		}
		return nil
	}}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "mail", mail, in, workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	if tries != 2 {
		t.Fatalf("mail ran %d times, want 2", tries)
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, mail))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "mail#0 (") || len(b.list()) != 0 {
		t.Fatalf("a retried call with no key: %v, book %v", err, b.list())
	}
	if res, err := undo.Run(ctx, store, "order-1", actions(t, mail), undo.Skip("mail#0")); err != nil || len(res.Undone) != 0 {
		t.Fatalf("skipped: %v %v", res, err)
	}
}

// An effect undone before an operator's NextKey reset is not undone again
// by the recovery after it: both plans name it from its first success.
func TestUndoNeverUndoesTwiceAcrossANextKeyReset(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	timeout := false
	charge := act{name: "charge", keyed: true, book: b, fail: func(string) error {
		if timeout {
			return errors.New("timed out")
		}
		return nil
	}}
	ship := act{name: "ship", fail: func(string) error { return workflow.Permanent(errors.New("no carrier")) }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail")
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil || len(b.list()) != 1 {
		t.Fatalf("first undo: %v, book %v", err, b.list())
	}
	operatorReset(t, store, "order-1", journal.ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}})
	timeout = true
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("charge did not time out")
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge), undo.Skip("charge#0"))
	if err != nil || !slices.Equal(res.Undone, []string{"a1/charge#0"}) || len(b.list()) != 1 {
		t.Fatalf("after a NextKey reset: %v %v, book %v: want the first refund only", res, err, b.list())
	}
}

// A call without a key of which an earlier try may have acted is refused
// until Skip names it, though its last answer was a success, which counts for
// one effect only, or a no.
func TestAnUnsureCallIsRefused(t *testing.T) {
	ctx := context.Background()
	for _, status := range []journal.Status{journal.StatusDone, journal.StatusFailed} {
		t.Run(string(status), func(t *testing.T) {
			b := &book{}
			mail := act{name: "mail", book: b}
			mem := newStore()
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "mail", mail, in) })
			if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(mem), workflow.RunIDOf("r")); err != nil {
				t.Fatal(err)
			}
			store := doubted{mem, status}
			var nc *undo.NotCoveredError
			if _, err := undo.Run(ctx, store, "r", actions(t, mail)); !errors.As(err, &nc) || !slices.Equal(nc.Keys, []string{"mail#0"}) || len(b.list()) != 0 {
				t.Fatalf("got %v, undone %v", err, b.list())
			}
			if res, err := undo.Run(ctx, store, "r", actions(t, mail), undo.Skip("mail#0")); err != nil || len(res.Undone) != 0 {
				t.Fatalf("skipped: %+v %v", res, err)
			}
		})
	}
}
