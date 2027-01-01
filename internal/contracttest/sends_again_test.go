package contracttest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
)

// mailbox is a host that keeps each signal as a store does: one delivery id once for each run.
type mailbox struct {
	workflow.Host
	kept map[workflow.RunID][]string // by run, the ids of what it kept
}

func (m *mailbox) keep(run workflow.RunID, id string) {
	if !slices.Contains(m.kept[run], id) {
		m.kept[run] = append(m.kept[run], id)
	}
}

func (m *mailbox) Deliver(_ context.Context, to workflow.RunRef, d workflow.Delivery) error {
	m.keep(to.ID, d.ID)
	return nil
}

// Start finds the run of a key again, and gives it the signal of the start.
func (m *mailbox) Start(_ context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	id := workflow.RunID(req.Key)
	_, was := m.kept[id]
	m.keep(id, req.Signal.ID)
	if was {
		return workflow.RunRef{Flow: req.Flow, ID: id}, workflow.ErrExists
	}
	return workflow.RunRef{Flow: req.Flow, ID: id}, nil
}

// twice runs one Run whose first try does its work for the units of first and then fails, and
// whose second try does it for those of second.
func twice(t *testing.T, first, second []string, each func(ctx context.Context, unit string) error) {
	t.Helper()
	tries := 0
	fl := workflow.Define("tell", func(ctx workflow.Ctx, _ string) (int, error) {
		return workflow.Run(ctx, "tell-all", func(ctx context.Context) (int, error) {
			tries++
			units := second
			if tries == 1 {
				units = first
			}
			for _, u := range units {
				if err := each(ctx, u); err != nil {
					return 0, err
				}
			}
			if tries == 1 {
				return 0, errors.New("the connection broke after the sends")
			}
			return len(units), nil
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
	})
	if _, err := workflow.RunInline(bg, fl, "x"); err != nil {
		t.Fatalf("setting: the flow ends done at its second try: %v", err)
	}
	if tries != 2 {
		t.Fatalf("setting: the function ran %d times, want 2", tries)
	}
}

func (m *mailbox) wantOneEach(t *testing.T, runs int) {
	t.Helper()
	if len(m.kept) != runs {
		t.Fatalf("setting: %d runs were reached, want %d", len(m.kept), runs)
	}
	for run, ids := range m.kept {
		if len(ids) != 1 {
			t.Errorf("run %s kept the signal %d times, under %q: a call that runs again sends it once", run, len(ids), ids)
		}
	}
}

// TestSendToSeveralRunsOnce: a call tells several runs the same, and is made again. Each run
// keeps the signal once, in whatever order the second try comes to them, and also when one
// of them is no longer on the list.
func TestSendToSeveralRunsOnce(t *testing.T) {
	back := workflow.NewSignal[string]("in-stock")
	for _, c := range []struct {
		name   string
		second []string
	}{
		{"the same order", []string{"a", "b", "c"}},
		{"another order", []string{"c", "a", "b"}},
		{"the first is off the list", []string{"b", "c"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := &mailbox{kept: map[workflow.RunID][]string{}}
			twice(t, []string{"a", "b", "c"}, c.second, func(ctx context.Context, unit string) error {
				return workflow.Send(ctx, m, workflow.RunRef{ID: workflow.RunID(unit)}, back, "lamp")
			})
			m.wantOneEach(t, 3)
		})
	}
}

// The name of a run is taken apart right: two names whose parts would read alike when they
// are put together are two runs, and a run is the same one whatever a ref says beside its ID.
func TestSendsTellRunsApart(t *testing.T) {
	back := workflow.NewSignal[string]("in-stock")
	ids := map[string]workflow.RunRef{}
	h := newHost()
	fl := workflow.Define("tell", func(ctx workflow.Ctx, _ string) (int, error) {
		return workflow.Run(ctx, "tell-all", func(ctx context.Context) (int, error) {
			for _, to := range []workflow.RunRef{
				{ID: "ab"}, {Flow: "ab"}, {Key: "ab"}, {Flow: "a", Key: "b"}, {Flow: "a", Key: `","b`}, {Flow: "a\",\"", Key: "b"},
			} {
				if err := workflow.Send(ctx, h, to, back, "lamp"); err != nil {
					return 0, err
				}
				id := h.deliveries[len(h.deliveries)-1].ID
				if other, ok := ids[id]; ok {
					t.Errorf("%+v and %+v are sent to under one id, %s", to, other, id)
				}
				ids[id] = to
			}
			return 0, workflow.Send(ctx, h, workflow.RunRef{ID: "ab", Flow: "f", Key: "k"}, back, "lamp")
		})
	})
	if _, err := workflow.RunInline(bg, fl, "x"); err != nil {
		t.Fatal(err)
	}
	first, last := h.deliveries[0].ID, h.deliveries[len(h.deliveries)-1].ID
	if want := strings.TrimSuffix(first, "#0") + "#1"; last != want {
		t.Errorf("a second send to the run ab went out under %s, want %s", last, want)
	}
}

// TestStartWithSignalOnce is the same for the first signal of several starts.
func TestStartWithSignalOnce(t *testing.T) {
	gone := workflow.NewSignal[string]("go")
	child := workflow.Define("parcel", func(workflow.Ctx, string) (string, error) { return "", nil }, workflow.Accepts(gone))
	for _, second := range [][]string{{"a", "b"}, {"b", "a"}, {"b"}} {
		t.Run(fmt.Sprint(second), func(t *testing.T) {
			m := &mailbox{kept: map[workflow.RunID][]string{}}
			twice(t, []string{"a", "b"}, second, func(ctx context.Context, unit string) error {
				_, err := child.Start(ctx, m, unit, workflow.WithSignal(gone, "now"))
				return err
			})
			m.wantOneEach(t, 2)
		})
		t.Run(fmt.Sprint(second, " with a key"), func(t *testing.T) {
			m := &mailbox{kept: map[workflow.RunID][]string{}}
			twice(t, []string{"a", "b"}, second, func(ctx context.Context, unit string) error {
				_, err := child.Start(ctx, m, "all", workflow.Key(unit), workflow.WithSignal(gone, "now"))
				if errors.Is(err, workflow.ErrExists) {
					return nil
				}
				return err
			})
			m.wantOneEach(t, 2)
		})
	}
}
