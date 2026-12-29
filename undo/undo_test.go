package undo_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	workflow "github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// book records what the test actions did and undid.
type book struct {
	mu     sync.Mutex
	undone []string
}

func (b *book) add(s string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.undone = append(b.undone, s)
}

func (b *book) list() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.undone)
}

// act is a test action with an undo.
type act struct {
	name  string
	keyed bool
	fail  func(in string) error
	book  *book
	runs  *int
	// undoFail, when set, is the Undo's error.
	undoFail func() error
	// keys, when set, gets the CallKey of every Undo.
	keys *[]string
	// keyedBy, when set, says whether the action is keyed now.
	keyedBy *bool
}

func (a act) Name() string { return a.name }
func (a act) Keyed() bool {
	if a.keyedBy != nil {
		return *a.keyedBy
	}
	return a.keyed
}
func (a act) Run(_ context.Context, in string) (string, error) {
	if a.runs != nil {
		*a.runs++
	}
	if a.fail != nil {
		if err := a.fail(in); err != nil {
			return "", err
		}
	}
	return a.name + "(" + in + ")", nil
}
func (a act) CanUndo() bool { return a.book != nil }
func (a act) Undo(ctx context.Context, in, out string) error {
	if a.keys != nil {
		k, _ := workflow.CallKey(ctx)
		*a.keys = append(*a.keys, k)
	}
	if a.undoFail != nil {
		if err := a.undoFail(); err != nil {
			return err
		}
	}
	a.book.add(a.name + ":" + in + "=" + out)
	return nil
}

func actions(t *testing.T, as ...act) []undo.Action {
	t.Helper()
	var out []undo.Action
	for _, a := range as {
		u, ok := undo.Undoable[string, string](a)
		if !ok {
			t.Fatalf("%s has no undo", a.name)
		}
		out = append(out, u)
	}
	return out
}

func TestUndoNewestFirst(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"mail#0", "charge#0"}; !slices.Equal(res.Undone, want) {
		t.Fatalf("undone %v, want %v", res.Undone, want)
	}
	if want := []string{"mail:o1=mail(o1)", "charge:o1=charge(o1)"}; !slices.Equal(b.list(), want) {
		t.Fatalf("book %v, want %v", b.list(), want)
	}
	// The undo is a run: asked again, it returns its saved result and undoes
	// nothing twice.
	if res, err = undo.Run(ctx, store, "order-1", actions(t, charge, mail)); err != nil || len(res.Undone) != 2 {
		t.Fatalf("again: %v %v", res, err)
	}
	if len(b.list()) != 2 {
		t.Fatalf("undone twice: %v", b.list())
	}
}

func TestUndoRefusesWhatItCannotCover(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "mail#0") {
		t.Fatalf("missing undo: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("a refused undo undid %v", b.list())
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge), undo.Skip("mail#0"))
	if err != nil || !slices.Equal(res.Undone, []string{"charge#0"}) {
		t.Fatalf("with Skip: %v %v", res, err)
	}
}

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
	store := journal.NewMemoryJournal()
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
	store := journal.NewMemoryJournal()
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

// An effect its compensation undid is not undone again, and the compensation
// needs no undo of its own.
func TestUndoSkipsWhatACompensationUndid(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, hold := act{name: "charge", keyed: true, book: b}, act{name: "hold", keyed: true, book: b}
	refund := act{name: "refund", keyed: true}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "hold", hold, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		ref, ok := workflow.LastCall(ctx)
		if !ok {
			return "", errors.New("no last call")
		}
		_, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in)
		return "", errors.Join(err, errors.New("carrier gone"))
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge, hold))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(res.Undone, []string{"hold#0"}) {
		t.Fatalf("undone %v, want only hold#0", res.Undone)
	}
}

// Undo reaches into the child runs a Call started, at the Call's place.
func TestUndoCoversChildren(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, label, mail := act{name: "charge", keyed: true, book: b}, act{name: "label", keyed: true, book: b}, act{name: "mail", book: b}
	pay := workflow.Define("payment", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "label", label, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, mail, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "pay#0/label#0") {
		t.Fatalf("child effect with no undo: %v", err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, mail, charge, label))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"mail#0", "pay#0/label#0", "pay#0/charge#0"}; !slices.Equal(res.Undone, want) {
		t.Fatalf("undone %v, want %v", res.Undone, want)
	}
}

func TestUndoRefusesARehearsal(t *testing.T) {
	ctx := context.Background()
	store := journal.NewMemoryJournal()
	v, err := store.View(ctx, "nothing")
	if !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("view of no run: %v %v", v, err)
	}
	if _, err := undo.Run(ctx, store, "nothing", nil); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("undo of no run: %v", err)
	}
	runs := dryRuns(t, store)
	if len(runs) != 1 {
		t.Fatalf("dry runs %v", runs)
	}
	if _, err := undo.Run(ctx, store, runs[0], nil); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "rehearsal") {
		t.Fatalf("undo of a rehearsal: %v", err)
	}
}

type readOnly struct{}

func (readOnly) Name() string                                     { return "read" }
func (readOnly) ReadOnly() bool                                   { return true }
func (readOnly) Run(_ context.Context, in string) (string, error) { return in, nil }

// dryRuns finds the rehearsal's run id by its label through the Observer.
func dryRuns(t *testing.T, store *journal.MemoryJournal) []workflow.RunID {
	t.Helper()
	var ids []workflow.RunID
	fl := workflow.Define("probe", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "read", readOnly{}, in)
	})
	_, err := workflow.RunInline(context.Background(), fl, "y", workflow.Store(store), workflow.DryRun(), workflow.Observe(func(o workflow.Observed) {
		if !slices.Contains(ids, o.Run) {
			ids = append(ids, o.Run)
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

// Read-only calls need no undo.
func TestUndoNeedsNoUndoForAReadOnlyCall(t *testing.T) {
	ctx := context.Background()
	fl := workflow.Define("probe", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "read", readOnly{}, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "x", workflow.Store(store), workflow.RunIDOf("probe-1")); err != nil {
		t.Fatal(err)
	}
	if res, err := undo.Run(ctx, store, "probe-1", nil); err != nil || len(res.Undone) != 0 {
		t.Fatalf("%v %v", res, err)
	}
}

type noEffect struct{}

func (noEffect) Name() string                                     { return "wait" }
func (noEffect) NoEffect() bool                                   { return true }
func (noEffect) Run(_ context.Context, in string) (string, error) { return in, nil }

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
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "x", workflow.Store(store), workflow.RunIDOf("probe-2")); err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "probe-2", actions(t, charge))
	if err != nil || len(res.Undone) != 1 {
		t.Fatalf("undo of a run with a no-effect call: %v %v", res, err)
	}
}

// A compensation that may or may not have run leaves its target untold.
func TestUndoRefusesAnUnknownCompensation(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	refund := act{name: "refund", keyed: true, fail: func(string) error { return errors.New("timed out") }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		ref, ok := workflow.LastCall(ctx)
		if !ok {
			return "", errors.New("no last call")
		}
		_, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in)
		return "", errors.Join(err, errors.New("carrier gone"))
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "charge#0") {
		t.Fatalf("an unknown compensation: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v after a refusal", b.list())
	}
}

// A child whose Call a done compensation undid in an old attempt is not
// undone again; the child a later attempt's Call started is.
func TestUndoKeepsAChildsCompensationAcrossAttempts(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	failing := true
	charge := act{name: "charge", keyed: true, book: b}
	refund := act{name: "refund", keyed: true}
	ship := act{name: "ship", book: b, fail: func(string) error {
		if failing {
			return workflow.Permanent(errors.New("no carrier"))
		}
		return nil
	}}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		if failing {
			ref, ok := workflow.LastCall(ctx)
			if !ok {
				return "", errors.New("no last call")
			}
			if _, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in); err != nil {
				return "", err
			}
		}
		return workflow.Do(ctx, "ship", ship, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail")
	}
	failing = false
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1"), workflow.ResetFrom(journal.FromStart)); err != nil {
		t.Fatal(err)
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge, ship)); err != nil {
		t.Fatal(err)
	}
	// The reset's Call started a new child, which charged again: that one
	// charge is undone; the first child's, which the refund undid, is not.
	charges := 0
	for _, u := range b.list() {
		if strings.HasPrefix(u, "charge:") {
			charges++
		}
	}
	if charges != 1 {
		t.Fatalf("undid %v: want the second child's charge only", b.list())
	}
}

func TestUndoRefusesTwoActionsOfOneName(t *testing.T) {
	b := &book{}
	charge := act{name: "charge", book: b}
	_, err := undo.Run(context.Background(), journal.NewMemoryJournal(), "order-1", actions(t, charge, charge))
	if !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("two actions named charge: %v", err)
	}
}

// A run that has not stopped may still make effects.
func TestUndoRefusesARunThatHasNotStopped(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", book: b}
	go_ := workflow.NewSignal[string]("go")
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "go", go_)
	}, workflow.Accepts(go_))
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("the order did not wait: %v", err)
	}
	if _, err := undo.Run(ctx, store, "order-1", actions(t, charge)); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "waiting") {
		t.Fatalf("undo of a waiting run: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v", b.list())
	}
}

// forgetful is a journal that lost the history of one generation, as
// retention prunes it.
type forgetful struct {
	journal.InlineStore
	generation int
}

func (f forgetful) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := f.InlineStore.View(ctx, run)
	v.Past = slices.DeleteFunc(slices.Clone(v.Past), func(s journal.Stretch) bool { return s.Generation == f.generation })
	return v, err
}

// A generation whose history is gone may have had effects, so undo refuses
// until a person names it; one that is kept and made no records is judged by
// its body's trace, which Skip names (design 4.18).
func TestUndoRefusesAGenerationItCannotSee(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	var fl workflow.Flow[int, string]
	fl = workflow.Define("loop", func(ctx workflow.Ctx, n int) (string, error) {
		if n > 1 { // generation 1 makes no records
			return "", fl.ContinueAsNew(ctx, n-1)
		}
		return workflow.Do(ctx, "charge", charge, "o1")
	})
	run := func(id workflow.RunID) journal.InlineStore {
		store := journal.NewMemoryJournal()
		if _, err := workflow.RunInline(ctx, fl, 2, workflow.Store(store), workflow.RunIDOf(id)); err != nil {
			t.Fatal(err)
		}
		return store
	}
	lost := forgetful{run("loop-1"), 1}
	_, err := undo.Run(ctx, lost, "loop-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "g1 (") {
		t.Fatalf("a generation with no history: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v after a refusal", b.list())
	}
	if res, err := undo.Run(ctx, lost, "loop-1", actions(t, charge), undo.Skip("g1")); err != nil || !slices.Equal(res.Undone, []string{"g2/charge#0"}) {
		t.Fatalf("with g1 skipped: %v %v", res, err)
	}
	if res, err := undo.Run(ctx, run("loop-2"), "loop-2", actions(t, charge), undo.Skip("g1/~body")); err != nil || !slices.Equal(res.Undone, []string{"g2/charge#0"}) {
		t.Fatalf("with g1 kept: %v %v", res, err)
	}
}

// pruning is a store that left only the line of the first generation of one
// run, as retention leaves it (design 4.18).
type pruning struct {
	journal.InlineStore
	run  workflow.RunID
	line journal.PrunedStretch
}

func (p pruning) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := p.InlineStore.View(ctx, run)
	v.Past = slices.Clone(v.Past)
	for i, s := range v.Past {
		if run == p.run && s.Generation == 1 {
			v.Past[i].Records, v.Past[i].Children, v.Past[i].Pruned = nil, nil, &p.line
		}
	}
	return v, err
}

// Undo refuses a run whose pruned generation did something or started a
// child, naming it, until Skip does; one that did nothing is covered.
func TestUndoRefusesAPrunedGeneration(t *testing.T) {
	ctx := context.Background()
	var fl workflow.Flow[int, string]
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	fl = workflow.Define("loop", func(ctx workflow.Ctx, n int) (string, error) {
		out, err := workflow.Do(ctx, "charge", charge, strconv.Itoa(n))
		if err != nil || n == 1 {
			return out, err
		}
		return "", fl.ContinueAsNew(ctx, n-1)
	})
	for name, c := range map[string]struct {
		line    journal.PrunedStretch
		refused bool
	}{
		"an effect stood":    {journal.PrunedStretch{Stood: true}, true},
		"it started a child": {journal.PrunedStretch{Children: 1}, true},
		"it did nothing":     {journal.PrunedStretch{Took: true}, false},
	} {
		t.Run(name, func(t *testing.T) {
			*b = book{}
			mem := journal.NewMemoryJournal()
			if _, err := workflow.RunInline(ctx, fl, 2, workflow.Store(mem), workflow.RunIDOf("loop-1")); err != nil {
				t.Fatal(err)
			}
			store := pruning{mem, "loop-1", c.line}
			var opts []undo.Option
			if c.refused {
				_, err := undo.Run(ctx, store, "loop-1", actions(t, charge))
				if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "g1 (generation 1 of run loop-1 was pruned") {
					t.Fatalf("a pruned generation: %v", err)
				}
				if len(b.list()) != 0 {
					t.Fatalf("undid %v after a refusal", b.list())
				}
				opts = append(opts, undo.Skip("g1"))
			}
			if res, err := undo.Run(ctx, store, "loop-1", actions(t, charge), opts...); err != nil || !slices.Equal(res.Undone, []string{"g2/charge#0"}) {
				t.Fatalf("undone %v: %v", res, err)
			}
		})
	}
}

// A child is not undone alone when the generation of its parent that started
// it was pruned: whether a compensation undid it already cannot be told.
func TestUndoOfAChildOfAPrunedGeneration(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	child := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
	var fl workflow.Flow[int, string]
	fl = workflow.Define("months", func(ctx workflow.Ctx, n int) (string, error) {
		if n == 1 {
			return "", nil
		}
		if _, err := workflow.Call(ctx, "pay", child, "o1"); err != nil {
			return "", err
		}
		return "", fl.ContinueAsNew(ctx, n-1)
	})
	mem := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, 2, workflow.Store(mem), workflow.RunIDOf("months-1")); err != nil {
		t.Fatal(err)
	}
	v, err := mem.View(ctx, "months-1")
	if err != nil || len(v.Past) != 1 || len(v.Past[0].Children) != 1 {
		t.Fatalf("set up: %+v %v", v.Past, err)
	}
	kid := v.Past[0].Children[0].Run
	if _, err := undo.Run(ctx, pruning{mem, "months-1", journal.PrunedStretch{Children: 1}}, kid, actions(t, charge)); !errors.Is(err, undo.ErrNotCovered) || len(b.list()) != 0 {
		t.Fatalf("under a pruned generation: %v, undone %v", err, b.list())
	}
	if res, err := undo.Run(ctx, mem, kid, actions(t, charge)); err != nil || !slices.Equal(res.Undone, []string{"charge#0"}) {
		t.Fatalf("with the parent's history kept: %v %v", res, err)
	}
}

// Each generation numbers its calls from 0, so undo names them as the run
// page does, "g<n>/charge#0": a Skip of one never skips the other.
func TestUndoNamesCallsByGeneration(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	var fl workflow.Flow[int, string]
	fl = workflow.Define("loop", func(ctx workflow.Ctx, n int) (string, error) {
		out, err := workflow.Do(ctx, "charge", charge, strconv.Itoa(n))
		if err != nil || n == 1 {
			return out, err
		}
		return "", fl.ContinueAsNew(ctx, n-1)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, 2, workflow.Store(store), workflow.RunIDOf("loop-1")); err != nil {
		t.Fatal(err)
	}
	_, err := undo.Run(ctx, store, "loop-1", nil, undo.Skip("charge#0"))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "g1/charge#0") || !strings.Contains(err.Error(), "g2/charge#0") {
		t.Fatalf("a Skip of a name no generation has: %v", err)
	}
	res, err := undo.Run(ctx, store, "loop-1", actions(t, charge))
	if err != nil || !slices.Equal(res.Undone, []string{"g2/charge#0", "g1/charge#0"}) || len(b.list()) != 2 {
		t.Fatalf("undone %v (%v), book %v", res.Undone, err, b.list())
	}
}

// An undo run is never reused for other options or a target that moved on.
func TestUndoRunsAgainForOtherOptionsOrNewEffects(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", book: b}
	ship := act{name: "ship", fail: func(string) error { return workflow.Permanent(errors.New("no carrier")) }}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("ship did not fail")
	}
	if res, err := undo.Run(ctx, store, "order-1", nil, undo.Skip("charge#0")); err != nil || len(res.Undone) != 0 {
		t.Fatalf("skip all: %v %v", res, err)
	}
	if res, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil || len(res.Undone) != 1 || len(b.list()) != 1 {
		t.Fatalf("after a skip, with the action: %v %v, book %v", res, err, b.list())
	}
	// A reset runs charge again: a new effect, so a new undo run undoes it.
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1"), workflow.ResetFrom(journal.FromStart)); err == nil {
		t.Fatal("ship did not fail again")
	}
	if res, err := undo.Run(ctx, store, "order-1", actions(t, charge)); err != nil || len(res.Undone) == 0 || len(b.list()) < 2 {
		t.Fatalf("after a reset: %v %v, book %v", res, err, b.list())
	}
}

// waitingChild reports one child run as still waiting, as a detached child
// would be.
type waitingChild struct {
	journal.InlineStore
	child journal.RunID
}

func (s waitingChild) View(ctx context.Context, id journal.RunID) (journal.View, error) {
	v, err := s.InlineStore.View(ctx, id)
	if id == s.child {
		v.Status = journal.RunWaiting
	}
	return v, err
}

func TestUndoRefusesAChildThatHasNotStopped(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Call(ctx, "pay", pay, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	v, err := store.View(ctx, "order-1")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("children %v %v", v.Children, err)
	}
	_, err = undo.Run(ctx, waitingChild{store, v.Children[0].Run}, "order-1", actions(t, charge))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "pay#0") || !strings.Contains(err.Error(), "waiting") {
		t.Fatalf("a waiting child: %v", err)
	}
	if _, err = undo.Run(ctx, waitingChild{store, v.Children[0].Run}, "order-1", actions(t, charge), undo.Skip("pay#0", "pay#0/charge#0")); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("a Skip passed over a waiting child: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v", b.list())
	}
}

// sealed is a codec the undo's store does not have.
type sealed struct{}

func (sealed) Name() string { return "sealed" }
func (sealed) Marshal(_ context.Context, _ journal.CodecInfo, v any) ([]byte, error) {
	return json.Marshal(v)
}
func (sealed) Unmarshal(_ context.Context, _ journal.CodecInfo, b []byte, v any) error {
	return json.Unmarshal(b, v)
}

// Payloads undo cannot open are refused while planning, before any undo.
func TestUndoRefusesPayloadsItCannotOpen(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	mail, charge := act{name: "mail", book: b}, act{name: "charge", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	mem := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(journal.WithCodec(mem, sealed{})), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	_, err := undo.Run(ctx, mem, "order-1", actions(t, mail, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "codec") {
		t.Fatalf("payloads under another codec: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v before refusing", b.list())
	}
	if res, err := undo.Run(ctx, journal.WithCodec(mem, sealed{}), "order-1", actions(t, mail, charge)); err != nil || len(res.Undone) != 2 {
		t.Fatalf("with the codec: %v %v", res, err)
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
	store := journal.NewMemoryJournal()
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

// A child a compensating Call started is the compensation itself: undo never
// reverses it (that would charge the customer again).
func TestUndoLeavesACompensatingChildAlone(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, refund := act{name: "charge", keyed: true, book: b}, act{name: "refund", keyed: true, book: b}
	back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "refund", refund, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		ref, ok := workflow.LastCall(ctx)
		if !ok {
			return "", errors.New("no last call")
		}
		_, err := workflow.Call(workflow.Compensating(ctx, ref), "back", back, in)
		return "", errors.Join(err, errors.New("carrier gone"))
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge, refund))
	if err != nil || len(res.Undone) != 0 || len(b.list()) != 0 {
		t.Fatalf("undone %v (%v), book %v: want nothing", res, err, b.list())
	}
}

// An undo run that failed resumes when Run is called again: what it undid
// stays undone, even after a signal reached the stopped target, and the
// error carries what was undone.
func TestUndoResumesAFailedUndoRun(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	down := true
	charge := act{name: "charge", book: b, undoFail: func() error {
		if down {
			return workflow.Permanent(errors.New("provider down"))
		}
		return nil
	}}
	mail := act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", mail, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("carrier gone"))
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail))
	if err == nil || !slices.Equal(res.Undone, []string{"mail#0"}) {
		t.Fatalf("first undo: %v %v", res, err)
	}
	if _, err := store.Deliver(ctx, "order-1", journal.Record{ID: "late", Output: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	down = false
	res, err = undo.Run(ctx, store, "order-1", actions(t, charge, mail))
	if err != nil || !slices.Equal(res.Undone, []string{"mail#0", "charge#0"}) {
		t.Fatalf("resumed undo: %v %v", res, err)
	}
	if got := b.list(); len(got) != 2 {
		t.Fatalf("book %v: want mail and charge undone once each", got)
	}
}

// operatorReset resets a stopped run as an operator would.
func operatorReset(t *testing.T, store *journal.MemoryJournal, run journal.RunID, req journal.ResetRequest) {
	t.Helper()
	ctx := context.Background()
	b, err := store.Begin(ctx, journal.BeginRequest{Run: run, Operator: true, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	req.Now = time.Now()
	if _, err := store.Reset(ctx, run, b.Lease, req); err != nil {
		t.Fatal(err)
	}
}

// An effect a reset kept with KeepCompensated stands, although a
// compensation once undid it: undo undoes it.
func TestUndoUndoesWhatAResetKept(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, refund := act{name: "charge", keyed: true, book: b}, act{name: "refund", keyed: true}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	giveBack := true
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		if !giveBack {
			return "shipped", nil
		}
		ref, _ := workflow.LastCall(ctx)
		_, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in)
		return "", errors.Join(err, workflow.Permanent(errors.New("carrier gone")))
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	operatorReset(t, store, "order-1", journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0"}})
	giveBack = false
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if err != nil || len(b.list()) != 1 {
		t.Fatalf("undone %v (%v), book %v: the kept charge stands and is undone once", res, err, b.list())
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
	store := journal.NewMemoryJournal()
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

// Calling Run again with other options after an undo failed undoes only what
// is not undone yet, and the failed undo runs again under its own key.
func TestUndoNeverUndoesTwiceAcrossCalls(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	var keys []string
	down := true
	charge := act{name: "charge", book: b, keys: &keys, undoFail: func() error {
		if down {
			return errors.New("timed out")
		}
		return nil
	}}
	mail := act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", mail, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("carrier gone"))
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	res, err := undo.Run(short, store, "order-1", actions(t, charge, mail))
	cancel()
	if err == nil || !slices.Equal(res.Undone, []string{"mail#0"}) {
		t.Fatalf("first undo: %v %v", res, err)
	}
	// Other options: the mail is not undone again.
	if res, err := undo.Run(ctx, store, "order-1", actions(t, mail), undo.Skip("charge#0")); err != nil || !slices.Equal(res.Undone, []string{"mail#0"}) {
		t.Fatalf("with charge skipped: %v %v", res, err)
	}
	down = false
	if res, err := undo.Run(ctx, store, "order-1", actions(t, charge, mail)); err != nil || !slices.Equal(res.Undone, []string{"mail#0", "charge#0"}) {
		t.Fatalf("resumed: %v %v", res, err)
	}
	if got := b.list(); len(got) != 2 {
		t.Fatalf("book %v: want mail and charge undone once each", got)
	}
	if len(keys) < 2 || slices.ContainsFunc(keys, func(k string) bool { return k != keys[0] }) {
		t.Fatalf("charge undo keys %v: want one key for every try", keys)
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
	store := journal.NewMemoryJournal()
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
	store := journal.NewMemoryJournal()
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

func ExampleRun() {
	fmt.Println(undo.FlowName)
	// Output: workflow.undo
}

// A Call whose compensation may or may not have run leaves its child untold.
func TestUndoRefusesAChildAnUnknownCompensationReached(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	refund := act{name: "refund", keyed: true, fail: func(string) error { return errors.New("timed out") }}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		ref, ok := workflow.LastCall(ctx)
		if !ok {
			return "", errors.New("no last call")
		}
		_, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in)
		return "", errors.Join(err, errors.New("carrier gone"))
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the order did not fail")
	}
	_, err := undo.Run(ctx, store, "order-1", actions(t, charge))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "pay#0") {
		t.Fatalf("a child behind an unknown compensation: %v", err)
	}
	if len(b.list()) != 0 {
		t.Fatalf("undid %v after a refusal", b.list())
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
	store := journal.NewMemoryJournal()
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

// numAct reads the payloads its target saved as strings into ints.
type numAct struct{ book *book }

func (numAct) Name() string                                { return "charge" }
func (numAct) Run(context.Context, int) (int, error)       { return 0, nil }
func (numAct) CanUndo() bool                               { return true }
func (a numAct) Undo(_ context.Context, in, out int) error { a.book.add("charge"); return nil }

// A payload the undo cannot read (a changed type, a retired key) is refused
// before anything is undone, not halfway through.
func TestUndoOpensEveryPayloadBeforeUndoing(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	mail, charge := act{name: "mail", book: b}, act{name: "charge", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	num, ok := undo.Undoable[int, int](numAct{b})
	if !ok {
		t.Fatal("numAct has no undo")
	}
	res, err := undo.Run(ctx, store, "order-1", append(actions(t, mail), num))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "charge#0 (") || len(res.Undone) != 0 || len(b.list()) != 0 {
		t.Fatalf("a payload of another type: %v %v, book %v", res, err, b.list())
	}
}

// A target a reset moved while it was undone is not undone further: the
// plan no longer matches its effects.
func TestUndoStopsWhenTheTargetMoves(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	store := journal.NewMemoryJournal()
	mail := act{name: "mail", book: b, undoFail: func() error {
		operatorReset(t, store, "order-1", journal.ResetRequest{From: "mail#0"})
		return nil
	}}
	charge := act{name: "charge", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "order-1", actions(t, mail, charge))
	if !errors.Is(err, workflow.ErrMisuse) || !slices.Equal(res.Undone, []string{"mail#0"}) || !slices.Equal(b.list(), []string{"mail:o1=mail(o1)"}) {
		t.Fatalf("a target reset mid-undo: %v %v, book %v", res, err, b.list())
	}
}

// resumedOrder fails after charge and mail, and also ships once resumed on
// changed code. Undoing the effect named by at resumes it.
func resumedOrder(t *testing.T, at string) (*journal.MemoryJournal, []undo.Action, *book) {
	t.Helper()
	ctx := context.Background()
	b := &book{}
	store := journal.NewMemoryJournal()
	changed := false
	var fl workflow.Flow[string, string]
	resume := func() error {
		changed = true
		if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
			t.Error("the resumed run did not fail")
		}
		return nil
	}
	ship := act{name: "ship", book: b}
	mail, charge := act{name: "mail", book: b}, act{name: "charge", book: b}
	if at == "mail" {
		mail.undoFail = resume
	} else {
		charge.undoFail = resume
	}
	fl = workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", mail, in); err != nil {
			return "", err
		}
		if changed {
			if _, err := workflow.Do(ctx, "ship", ship, in); err != nil {
				return "", err
			}
		}
		return "", workflow.Permanent(errors.New("carrier gone"))
	})
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the run did not fail")
	}
	return store, actions(t, mail, charge, ship), b
}

// A resume that ends failed again, at the same generation and attempt, still
// moved the target: undo stops rather than report a rollback that misses
// what the resume did.
func TestUndoStopsWhenAResumeAddsAnEffect(t *testing.T) {
	ctx := context.Background()
	store, as, _ := resumedOrder(t, "mail")
	res, err := undo.Run(ctx, store, "order-1", as)
	if !errors.Is(err, workflow.ErrMisuse) || !slices.Equal(res.Undone, []string{"mail#0"}) {
		t.Fatalf("a resume between two effects: %v %v", res, err)
	}
	// After the last effect too.
	store, as, b := resumedOrder(t, "charge")
	res, err = undo.Run(ctx, store, "order-1", as)
	if !errors.Is(err, workflow.ErrMisuse) || !slices.Equal(res.Undone, []string{"mail#0", "charge#0"}) {
		t.Fatalf("a resume during the last effect: %v %v", res, err)
	}
	if res, err := undo.Run(ctx, store, "order-1", as); err != nil || len(res.Undone) != 3 || !slices.Equal(b.list(), []string{"mail:o1=mail(o1)", "charge:o1=charge(o1)", "ship:o1=ship(o1)"}) {
		t.Fatalf("called again: %v %v, book %v: want each undone once", res, err, b.list())
	}
}

// movingChild adds a record to one child run once moved is set, as a reset
// or resume of that child alone would.
type movingChild struct {
	journal.InlineStore
	child journal.RunID
	moved *bool
}

func (s movingChild) View(ctx context.Context, id journal.RunID) (journal.View, error) {
	v, err := s.InlineStore.View(ctx, id)
	if id == s.child && *s.moved {
		v.Records = append(v.Records, journal.Record{Key: "charge#1", Kind: journal.KindDo, Action: "charge", Status: journal.StatusDone, Seq: 99})
	}
	return v, err
}

// A child that moves while its parent is undone stops the undo too.
func TestUndoStopsWhenAChildMoves(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	moved := false
	charge := act{name: "charge", keyed: true, book: b}
	mail := act{name: "mail", book: b, undoFail: func() error { moved = true; return nil }}
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	v, err := store.View(ctx, "order-1")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("children %v %v", v.Children, err)
	}
	child := v.Children[0].Run
	res, err := undo.Run(ctx, movingChild{store, child, &moved}, "order-1", actions(t, mail, charge))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), string(child)) || !slices.Equal(res.Undone, []string{"mail#0"}) {
		t.Fatalf("a child moved mid-undo: %v %v", res, err)
	}
}

// A child run undone alone keeps its parent's saga link: what the parent's
// compensation of the Call already refunded is not refunded again, and a
// child whose Call nothing compensated is undone.
func TestUndoOfAChildKeepsItsParentsCompensation(t *testing.T) {
	ctx := context.Background()
	for _, compensate := range []bool{true, false} {
		b := &book{}
		charge := act{name: "charge", keyed: true, book: b}
		refund := act{name: "refund", keyed: true}
		pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Do(ctx, "charge", charge, in)
		})
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
				return "", err
			}
			if compensate {
				ref, _ := workflow.LastCall(ctx)
				if _, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in); err != nil {
					return "", err
				}
			}
			return "", workflow.Permanent(errors.New("no carrier"))
		})
		store := journal.NewMemoryJournal()
		if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
			t.Fatal("the run did not fail")
		}
		v, err := store.View(ctx, "order-1")
		if err != nil || len(v.Children) != 1 {
			t.Fatalf("children %v %v", v.Children, err)
		}
		child := v.Children[0].Run
		var res undo.Result
		if !compensate {
			// A parent that has not stopped may still compensate it.
			if _, err := undo.Run(ctx, waitingChild{store, "order-1"}, child, actions(t, charge)); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "under run order-1") || len(b.list()) != 0 {
				t.Fatalf("a child of a waiting parent: %v, book %v", err, b.list())
			}
			// A parent that moves while its child is undone stops the undo.
			moved := false
			charge.undoFail = func() error { moved = true; return nil }
			res, err = undo.Run(ctx, movingChild{store, "order-1", &moved}, child, actions(t, charge))
		} else {
			res, err = undo.Run(ctx, store, child, actions(t, charge))
		}
		if compensate {
			if !errors.Is(err, workflow.ErrMisuse) || len(b.list()) != 0 {
				t.Fatalf("a child its parent compensated: %v %v, book %v", res, err, b.list())
			}
			continue
		}
		if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "order-1 changed") || len(b.list()) != 1 {
			t.Fatalf("a parent that moved mid-undo: %v %v, book %v", res, err, b.list())
		}
		if res, err := undo.Run(ctx, store, child, actions(t, charge)); err != nil || len(b.list()) != 1 {
			t.Fatalf("a child nothing compensated: %v %v, book %v", res, err, b.list())
		}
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
	store := journal.NewMemoryJournal()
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

// A grandchild undone alone keeps the saga link of every run above it.
func TestUndoOfAGrandchildKeepsItsAncestorsCompensation(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge := act{name: "charge", keyed: true, book: b}
	refund := act{name: "refund", keyed: true}
	card := workflow.Define("card", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", charge, in)
	})
	pay := workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Call(ctx, "card", card, in)
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Call(ctx, "pay", pay, in); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", refund, in); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no carrier"))
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("order-1")); err == nil {
		t.Fatal("the run did not fail")
	}
	v, err := store.View(ctx, "order-1")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("children %v %v", v.Children, err)
	}
	pv, err := store.View(ctx, v.Children[0].Run)
	if err != nil || len(pv.Children) != 1 {
		t.Fatalf("grandchildren %v %v", pv.Children, err)
	}
	res, err := undo.Run(ctx, store, pv.Children[0].Run, actions(t, charge))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "order-1") || len(b.list()) != 0 {
		t.Fatalf("a grandchild its grandparent compensated: %v %v, book %v", res, err, b.list())
	}
	// An ancestor that has not stopped is refused too.
	if _, err := undo.Run(ctx, waitingChild{store, "order-1"}, v.Children[0].Run, actions(t, charge)); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("under a waiting run: %v", err)
	}
}
