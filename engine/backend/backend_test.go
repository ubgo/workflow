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

// wrapped answers for the abilities of another backend.
type wrapped struct {
	backend.Backend
	has []backend.Capability
}

func (w wrapped) Has(c backend.Capability) bool { return slices.Contains(w.has, c) }

type viewer struct{ bare }

func (viewer) View(context.Context, workflow.RunID) (journal.View, error) {
	return journal.View{}, nil
}

// An ability is what a backend says of itself, else what it implements, and a
// field ability is never implied.
func TestHas(t *testing.T) {
	if be := (viewer{bare{memory.New()}}); !backend.Has(be, backend.CapView) || backend.Has(be, backend.CapQuery) || backend.Has(be, backend.CapQueue) {
		t.Error("a backend that implements Viewer alone has CapView alone")
	}
	be := wrapped{has: []backend.Capability{backend.CapQueue}}
	if !backend.Has(be, backend.CapQueue) || backend.Has(be, backend.CapView) {
		t.Error("a backend with Abilities answers for itself")
	}
}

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
	be := wrapped{has: []backend.Capability{backend.CapSchedules, backend.CapTx}}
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

// A ref with no run in it is a mistake of the caller, not a run not found.
func TestFind(t *testing.T) {
	be := memory.New()
	for _, ref := range []workflow.RunRef{{}, {Flow: "f"}, {Key: "k"}} {
		if _, err := backend.Find(t.Context(), be, ref); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("%+v: %v, want ErrMisuse", ref, err)
		}
	}
	if _, err := backend.Find(t.Context(), be, workflow.RunRef{ID: "gone"}); !errors.Is(err, workflow.ErrNotFound) {
		t.Errorf("%v, want ErrNotFound", err)
	}
}

func TestLimit(t *testing.T) {
	if n, capped := backend.Max(3).N(); n != 3 || !capped {
		t.Errorf("Max(3) is %d, %v", n, capped)
	}
	if _, capped := backend.NoLimit.N(); capped || !backend.NoLimit.Valid() {
		t.Error("NoLimit has a cap, or is not valid")
	}
	if backend.Max(-1).Valid() || (backend.Limit{}).Valid() || !backend.Max(0).Valid() {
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
