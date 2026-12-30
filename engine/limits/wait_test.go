package limits

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// Forever is said only when every slot is known to be held by such a parent.
func TestForeverNeedsEveryHolder(t *testing.T) {
	up, other := Holder{Child: "c", Ancestor: true}, Holder{Child: "c"}
	for name, c := range map[string]struct {
		w    Wait
		want bool
	}{
		"the parent":              {Wait{Max: backend.MaxRuns(1), Held: 1, Holders: []Holder{up}}, true},
		"no holder":               {Wait{Max: backend.MaxRuns(0)}, false},
		"a run beside the parent": {Wait{Max: backend.MaxRuns(2), Held: 2, Holders: []Holder{up, other}}, false},
		"more holders than named": {Wait{Max: backend.MaxRuns(2), Held: 2, Holders: []Holder{up}}, false},
		"a slot is held outside":  {Wait{Max: backend.MaxRuns(2), Held: 1, Holders: []Holder{up}}, false},
		"no limit any more":       {Wait{Max: backend.NoLimit, Held: 1, Holders: []Holder{up}}, false},
	} {
		if got := c.w.Forever(); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}

// rows is a backend that answers from the rows it is given.
type rows struct {
	*memory.Backend
	byID map[workflow.RunID]backend.RunRow
	hold []workflow.RunID
	max  backend.Limit
}

func (r rows) Get(_ context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	row, ok := r.byID[ref.ID]
	if !ok {
		return row, workflow.ErrNotFound
	}
	return row, nil
}

func (r rows) Holding(context.Context, string) (int, backend.Limit, error) {
	return len(r.hold), r.max, nil
}

func (r rows) Holders(_ context.Context, _ string, n int) (out []backend.RunRow, all int, err error) {
	for _, id := range r.hold {
		if len(out) < n {
			out = append(out, r.byID[id])
		}
	}
	return out, len(r.hold), nil
}

// A child that waits for a slot its own parent holds waits for ever; a parent
// with a time limit, or one more thing to wait for, wakes by itself.
func TestWaitOf(t *testing.T) {
	for name, c := range map[string]struct {
		waits []journal.Waiting
		ever  bool
	}{
		"its child alone":   {[]journal.Waiting{{Child: "p/kid"}}, true},
		"with a time limit": {[]journal.Waiting{{Child: "p/kid", Until: time.Unix(1, 0)}}, false},
		"or a signal":       {[]journal.Waiting{{Child: "p/kid"}, {Signal: "go"}}, false},
	} {
		be := rows{Backend: memory.New(), max: backend.MaxRuns(1), hold: []workflow.RunID{"p"}, byID: map[workflow.RunID]backend.RunRow{
			"p": {ID: "p", Flow: "parent", Status: journal.RunWaiting, Waits: c.waits},
			"k": {ID: "k", Flow: "kid", Key: "p/kid", Status: journal.RunQueued, FullKey: "tenant", Parent: &journal.Parent{Run: "p"}},
		}}
		w, err := WaitOf(t.Context(), be, workflow.RunRef{ID: "k"})
		if err != nil || w.Key != "tenant" || w.Held != 1 || len(w.Holders) != 1 || w.Holders[0].Ref.ID != "p" || w.Holders[0].Child != "p/kid" {
			t.Fatalf("%s: %+v, %v; want the parent as holder", name, w, err)
		}
		if w.Forever() != c.ever || w.Holders[0].Ancestor != c.ever {
			t.Errorf("%s: for ever %v, ancestor %v, want %v", name, w.Forever(), w.Holders[0].Ancestor, c.ever)
		}
		if none, err := WaitOf(t.Context(), be, workflow.RunRef{ID: "p"}); err != nil || none.Key != "" {
			t.Errorf("%s: a run that waits for no limit: %+v, %v", name, none, err)
		}
	}
}

func TestWaitOfRefuses(t *testing.T) {
	be := rows{Backend: memory.New(), byID: map[workflow.RunID]backend.RunRow{"k": {ID: "k"}}}
	if _, err := WaitOf(t.Context(), be, workflow.RunRef{}); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("no run named: %v, want ErrMisuse", err)
	}
	if _, err := WaitOf(t.Context(), be, workflow.RunRef{ID: "gone"}); !errors.Is(err, workflow.ErrNotFound) {
		t.Errorf("an unknown run: %v, want ErrNotFound", err)
	}
	if _, err := WaitOf(t.Context(), struct{ backend.Backend }{be}, workflow.RunRef{ID: "k"}); !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("a backend without limits: %v, want ErrUnsupported", err)
	}
}
