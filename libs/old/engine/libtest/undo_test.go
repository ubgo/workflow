package libtest_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// ledger is what the outside world was asked to give back, in order.
type ledger struct {
	mu   sync.Mutex
	back []string
}

func (l *ledger) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.back)
}

// service is an action that makes something and can give it back.
type service struct {
	name string
	l    *ledger
}

func (s service) Name() string { return s.name }
func (service) Keyed() bool    { return true }
func (s service) Run(_ context.Context, order string) (string, error) {
	return s.name + " for " + order, nil
}
func (service) CanUndo() bool { return true }
func (s service) Undo(_ context.Context, _, made string) error {
	s.l.mu.Lock()
	defer s.l.mu.Unlock()
	s.l.back = append(s.l.back, made)
	return nil
}

// TestUndoOfAnEnginesRun: a run of the engine charged a card, had a child
// book a courier, booked a seat and failed. A second flow on the same engine
// and worker undoes it: newest first, the child's effect in its place, each
// given back once. Undoing it again gives the same answer and gives nothing
// back. It is the same whether the failed run was cancelled first, as the
// guide advises, or not.
func TestUndoOfAnEnginesRun(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(map[bool]string{false: "failed", true: "cancelled"}[cancelled], func(t *testing.T) { undoOnTheEngine(t, cancelled) })
	}
}

func undoOnTheEngine(t *testing.T, cancelled bool) {
	var l ledger
	card, courier, seat := service{"card", &l}, service{"courier", &l}, service{"seat", &l}
	ship := workflow.Define("undo-ship", func(ctx workflow.Ctx, order string) (string, error) {
		return workflow.Do(ctx, "courier", courier, order)
	})
	sell := workflow.Define("undo-sell", func(ctx workflow.Ctx, order string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", card, order); err != nil {
			return "", err
		}
		if _, err := workflow.Call(ctx, "ship", ship, order); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "seat", seat, order); err != nil {
			return "", err
		}
		return "", errors.New("the shop is closed")
	})
	be, actions := undoBackend(t, card, courier, seat)
	takeBack := workflow.Define("undo-take-back", func(ctx workflow.Ctx, id workflow.RunID) (undo.Result, error) {
		return workflow.Run(ctx, "undo", func(ctx context.Context) (undo.Result, error) {
			return undo.Run(ctx, be.Inline(), id, actions)
		})
	})
	ctx, eng := undoEngine(t, be, sell, ship, takeBack)

	sold, err := sell.Start(ctx, eng, "o1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sold.Result(ctx); err == nil {
		t.Fatal("the sale did not fail")
	}
	if cancelled {
		if err := sold.Cancel(ctx); err != nil {
			t.Fatal(err)
		}
	}
	undoneBy := func() undo.Result {
		t.Helper()
		run, err := takeBack.Start(ctx, eng, sold.Ref().ID)
		if err != nil {
			t.Fatal(err)
		}
		res, err := run.Result(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	undoRuns := func() []backend.RunRow {
		t.Helper()
		p, err := eng.Query(ctx, backend.RunQuery{Flow: undo.FlowName})
		if err != nil {
			t.Fatal(err)
		}
		return p.Runs
	}

	first := undoneBy()
	if want := []string{"seat#0", "ship#0/courier#0", "charge#0"}; !slices.Equal(first.Undone, want) {
		t.Fatalf("undone %v, want %v", first.Undone, want)
	}
	back := []string{"seat for o1", "courier for o1", "card for o1"}
	if got := l.list(); !slices.Equal(got, back) {
		t.Fatalf("given back %v, want %v", got, back)
	}
	rows := undoRuns()
	if len(rows) != len(back) || slices.ContainsFunc(rows, func(r backend.RunRow) bool { return r.Status != workflow.StatusDone }) {
		t.Fatalf("the undo runs %+v, want one that is done for each effect", rows)
	}

	second := undoneBy()
	if !slices.Equal(second.Undone, first.Undone) || !slices.Equal(second.Runs, first.Runs) {
		t.Fatalf("undone again: %+v, want %+v", second, first)
	}
	if got := l.list(); !slices.Equal(got, back) {
		t.Fatalf("given back after the second undo %v, want %v", got, back)
	}
	for i, r := range undoRuns() {
		if i >= len(rows) || r.ID != rows[i].ID || r.Attempt != rows[i].Attempt || !r.Ended.Equal(rows[i].Ended) {
			t.Fatalf("the second undo moved the undo run %+v", r)
		}
	}
	want := map[bool]workflow.RunStatus{false: workflow.StatusFailed, true: workflow.StatusCancelled}[cancelled]
	if row, err := eng.Get(ctx, sold.Ref()); err != nil || row.Status != want {
		t.Fatalf("the sale is %s (%v), want %s: undo leaves the run as it is", row.Status, err, want)
	}
}

// TestUndoAfterAPrune: a sale failed and stays, and was undone. A prune later takes all
// that is old and may go, and the sale is undone once more: nothing is given back twice.
// When the sale is cancelled, the next prune takes it and its undo runs.
func TestUndoAfterAPrune(t *testing.T) {
	var l ledger
	card := service{"card", &l}
	sell := workflow.Define("undo-old-sale", func(ctx workflow.Ctx, order string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", card, order); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("out of stock"))
	})
	be, actions := undoBackend(t, card)
	ctx, eng := undoEngine(t, be, sell)
	sold, err := sell.Start(ctx, eng, "o1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sold.Result(ctx); err == nil {
		t.Fatal("the sale did not fail")
	}
	undoAgain := func() undo.Result {
		t.Helper()
		res, err := undo.Run(ctx, be.Inline(), sold.Ref().ID, actions)
		if err != nil {
			t.Fatal(err)
		}
		if got := l.list(); len(got) != 1 {
			t.Fatalf("given back %v, want the card once", got)
		}
		return res
	}
	prune := func() (n int) {
		t.Helper()
		for range 3 {
			k, err := eng.Prune(ctx, time.Now().Add(time.Hour), 100)
			if err != nil {
				t.Fatal(err)
			}
			n += k
		}
		return n
	}
	planned := func() bool {
		t.Helper()
		p, err := undo.Plan(ctx, be.Inline(), sold.Ref().ID, actions)
		if err != nil || len(p.Effects) != 1 {
			t.Fatalf("the plan is %+v, %v; want one effect", p, err)
		}
		return p.Effects[0].Undone
	}

	if planned() {
		t.Fatal("the plan says that the charge is undone before it was")
	}
	first := undoAgain()
	if n := prune(); n != 0 {
		t.Errorf("pruned %d runs, want none: the failed sale stays, and its undo with it", n)
	}
	if second := undoAgain(); !slices.Equal(second.Runs, first.Runs) || !planned() {
		t.Errorf("undone again by %v, planned as undone: %v; want %v, true", second.Runs, planned(), first.Runs)
	}

	if err := sold.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	if n := prune(); n != 2 {
		t.Errorf("pruned %d runs, want the cancelled sale and its undo", n)
	}
}

// undoBackend is a memory backend, with the undo of each service.
func undoBackend(t *testing.T, services ...service) (*memory.Backend, []undo.Action) {
	t.Helper()
	var actions []undo.Action
	for _, s := range services {
		a, ok := undo.Undoable(s)
		if !ok {
			t.Fatalf("%s has no undo", s.name)
		}
		actions = append(actions, a)
	}
	return memory.New(), actions
}

// undoEngine is an engine on be with a worker for flows, until the test ends.
func undoEngine(t *testing.T, be *memory.Backend, flows ...workflow.Definition) (context.Context, *engine.Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	eng := engine.New(be, engine.Poll(10*time.Millisecond))
	w := eng.Worker()
	if err := w.Register(flows...); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker: %v", err)
		}
	})
	return ctx, eng
}
