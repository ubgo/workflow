package backend_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// bare is a backend with the interface and no ability.
type bare struct{ backend.Backend }

type viewer struct{ bare }

func (viewer) View(context.Context, workflow.RunID) (journal.View, error) {
	return journal.View{}, nil
}

// An ability with methods needs them, whatever the backend says of itself; it
// may say no to one it has the methods of. A field ability is never implied.
func TestHas(t *testing.T) {
	inside := memory.New()
	all := []backend.Capability{backend.CapView, backend.CapQuery, backend.CapLimits, backend.CapQueue}
	for name, c := range map[string]struct {
		be   backend.Backend
		want []backend.Capability
	}{
		"it has the methods of one, and says nothing": {viewer{bare{inside}}, []backend.Capability{backend.CapView}},
		"it embeds the type of another":               {struct{ *memory.Backend }{inside}, all},
		"it forwards Has and not the methods":         {forwards{inside, inside}, []backend.Capability{backend.CapQueue}},
		"it says no to one it has the methods of":     {denies{inside}, []backend.Capability{backend.CapView, backend.CapLimits, backend.CapQueue}},
	} {
		for _, a := range all {
			if got, want := backend.Has(c.be, a), slices.Contains(c.want, a); got != want {
				t.Errorf("%s: Has(%s) is %v", name, a, got)
			}
		}
	}
}

// As gives the methods of an ability when Has says that it is there, and names
// the missing one in its error.
func TestAs(t *testing.T) {
	inside := memory.New()
	if vw, err := backend.As[backend.Viewer](viewer{bare{inside}}, backend.CapView); err != nil || vw == nil {
		t.Errorf("a backend with the ability: %v, %v", vw, err)
	}
	for name, be := range map[string]backend.Backend{
		"it has not the methods":              bare{inside},
		"it says no and has the methods":      denies{inside},
		"it says yes and has not the methods": forwards{inside, inside},
	} {
		q, err := backend.As[backend.Querier](be, backend.CapQuery)
		if q != nil || !errors.Is(err, workflow.ErrUnsupported) || !strings.Contains(err.Error(), `"query"`) {
			t.Errorf("%s: %v, %v", name, q, err)
		}
	}
}

// forwards answers for the backend inside, whose optional methods it has not.
type forwards struct {
	backend.Backend
	inside *memory.Backend
}

func (f forwards) Has(c backend.Capability) bool { return f.inside.Has(c) }

type denies struct{ *memory.Backend }

func (d denies) Has(c backend.Capability) bool { return c != backend.CapQuery && d.Backend.Has(c) }

type told struct{ bare }

func (told) Features() journal.Features { return journal.Features{journal.InstantWake} }

// The features are what the backend says, else what its abilities imply.
func TestFeatures(t *testing.T) {
	if f := backend.Features(bare{}); len(f) != 0 {
		t.Errorf("no ability: %v", f)
	}
	if f := backend.Features(viewer{}); !slices.Equal(f, journal.Features{journal.RunHistory}) {
		t.Errorf("a viewer: %v", f)
	}
	be := struct {
		bare
		backend.Scheduler
		backend.TxBackend
	}{}
	if f := backend.Features(be); !slices.Equal(f, journal.Features{journal.Schedules, journal.ScheduleZones, journal.TxStart}) {
		t.Errorf("schedules and transactions: %v", f)
	}
	if f := backend.Features(told{}); !slices.Equal(f, journal.Features{journal.InstantWake}) {
		t.Errorf("a backend that says so itself: %v", f)
	}
}

func TestUnsupportedNamesTheAbility(t *testing.T) {
	err := backend.Unsupported(backend.CapPrune)
	if !errors.Is(err, workflow.ErrUnsupported) || !strings.Contains(err.Error(), `"prune"`) {
		t.Errorf("%v", err)
	}
}

func TestLimit(t *testing.T) {
	if n, capped := backend.MaxRuns(3).N(); n != 3 || !capped {
		t.Errorf("MaxRuns(3) is %d, %v", n, capped)
	}
	if _, capped := backend.NoLimit.N(); capped || !backend.NoLimit.Valid() {
		t.Error("NoLimit has a cap, or is not valid")
	}
	if backend.MaxRuns(-1).Valid() || (backend.Limit{}).Valid() || !backend.MaxRuns(0).Valid() {
		t.Error("only a number from 0 up is a valid limit")
	}
}

// A run's own version comes first, else the lowest that upgrades from it.
func TestServedFlowBody(t *testing.T) {
	f := backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 5, UpgradeFrom: 2}, {Version: 4, UpgradeFrom: 2}, {Version: 3}}}
	for pin, want := range map[int]int{3: 3, 2: 4, 1: 0} {
		if v, ok := f.Body(pin); v != want || ok != (want > 0) {
			t.Errorf("pin %d: body %d, %v, want %d", pin, v, ok, want)
		}
	}
}
