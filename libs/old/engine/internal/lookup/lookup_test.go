package lookup_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/memory"
)

// A ref with no run in it is a mistake of the caller, not a run not found.
func TestRun(t *testing.T) {
	be := memory.New()
	for _, ref := range []workflow.RunRef{{}, {Flow: "f"}, {Key: "k"}} {
		if _, err := lookup.Run(t.Context(), be, ref); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("%+v: %v, want ErrMisuse", ref, err)
		}
	}
	if _, err := lookup.Run(t.Context(), be, workflow.RunRef{ID: "gone"}); !errors.Is(err, workflow.ErrNotFound) {
		t.Errorf("%v, want ErrNotFound", err)
	}
}

// A node counts for an exact version as long as the claims of its flow say
// (LiveWithin), also when that is more than a minute.
func TestNeedLiveNode(t *testing.T) {
	fk := clock.NewFake(time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(fk))
	if _, _, err := be.Claim(t.Context(), backend.ClaimRequest{Node: "n", Lease: time.Minute, LiveWithin: time.Hour,
		Flows: map[string]backend.ServedFlow{"f": {Since: fk.Now(), Versions: []backend.ServedVersion{{Version: 3, UpgradeFrom: 2}}}}}); err != nil {
		t.Fatal(err)
	}
	if err := lookup.NeedLiveNode(t.Context(), be, "f", 3); err != nil {
		t.Errorf("the version it serves: %v", err)
	}
	if err := lookup.NeedLiveNode(t.Context(), be, "f", 2); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a version it only upgrades from: %v, want ErrMisuse", err)
	}
	fk.Advance(59 * time.Minute)
	if err := lookup.NeedLiveNode(t.Context(), be, "f", 3); err != nil {
		t.Errorf("within the hour its claim asked for: %v", err)
	}
	fk.Advance(2 * time.Minute)
	if err := lookup.NeedLiveNode(t.Context(), be, "f", 3); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("an hour after its last sign of life: %v, want ErrMisuse", err)
	}
}
