package versions_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/versions"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// program has a backend and the bodies it says it has.
type program struct {
	be   backend.Backend
	body int
}

func (h program) Backend() backend.Backend      { return h.be }
func (h program) Serves(_ string, pin int) bool { return h.body != 0 && pin == h.body }

// fleet is a backend one node of which serves version 3 of flow f, which also
// takes the runs of version 2, seen now.
func fleet(t *testing.T) *memory.Backend {
	t.Helper()
	fk := clock.NewFake(time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(fk))
	_, _, err := be.Claim(t.Context(), backend.ClaimRequest{Node: "n", Lease: time.Minute, LiveWithin: time.Hour,
		Flows: map[string]backend.ServedFlow{"f": {Since: fk.Now(), Versions: []backend.ServedVersion{{Version: 3, UpgradeFrom: 2}}}}})
	if err != nil {
		t.Fatal(err)
	}
	return be
}

// New runs are pinned only to a version somebody can run: a live node, the
// program itself, or nobody yet when it is forced.
func TestAVersionNobodyServesIsRefused(t *testing.T) {
	be := fleet(t)
	h := program{be: be}
	for v, ok := range map[int]bool{0: false, 1: false, 2: true, 3: true, 22: false} {
		for what, err := range map[string]error{
			"set":  versions.SetCurrent(t.Context(), h, "f", v, "op"),
			"ramp": versions.Ramp(t.Context(), h, "f", v, 10, "op"),
		} {
			if ok && err != nil || !ok && !errors.Is(err, workflow.ErrMisuse) {
				t.Errorf("%s version %d: %v, allowed %v", what, v, err, ok)
			}
		}
	}
	if err := versions.SetCurrent(t.Context(), program{be: be, body: 22}, "f", 22, "op"); err != nil {
		t.Errorf("a version the program serves: %v", err)
	}
	if err := versions.SetCurrent(t.Context(), h, "f", 23, "op", versions.Force()); err != nil {
		t.Errorf("forced: %v", err)
	}
	if v, err := versions.Read(t.Context(), h.Backend(), "f"); err != nil || v.Current != 23 || v.Mode != "set" {
		t.Errorf("%+v, %v; want version 23", v, err)
	}
}

func TestRampAndFleet(t *testing.T) {
	be := fleet(t)
	h := program{be: be}
	if err := versions.Ramp(t.Context(), h, "f", 2, 101, "op"); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a share of 101: %v, want ErrMisuse", err)
	}
	if err := versions.Ramp(t.Context(), h, "f", 2, 25, "op"); err != nil {
		t.Fatal(err)
	}
	if v, err := versions.Read(t.Context(), h.Backend(), "f"); err != nil || v.Current != 3 || v.Ramp != 2 || v.RampPct != 25 {
		t.Errorf("%+v, %v; want 25%% to version 2 beside version 3", v, err)
	}
	if err := versions.Ramp(t.Context(), h, "f", 99, 0, "op"); err != nil {
		t.Errorf("the end of a ramp sends nothing to its version: %v", err)
	}
	if err := versions.FollowFleet(t.Context(), h, "f", "op"); err != nil {
		t.Fatal(err)
	}
	if v, err := versions.Read(t.Context(), h.Backend(), "f"); err != nil || v.Mode != "fleet" || v.Current != 3 {
		t.Errorf("%+v, %v; want fleet mode at version 3", v, err)
	}
}

// A change is made from the setting its caller read, and says why.
func TestExpectAndReason(t *testing.T) {
	be := fleet(t)
	h := program{be: be}
	read, err := versions.Read(t.Context(), h.Backend(), "f")
	if err != nil {
		t.Fatal(err)
	}
	if err := versions.SetCurrent(t.Context(), h, "f", 2, "op", versions.Expect(read.Rev), nil, versions.Reason("canary")); err != nil {
		t.Fatal(err)
	}
	if err := versions.SetCurrent(t.Context(), h, "f", 3, "other", versions.Expect(read.Rev)); !errors.Is(err, journal.ErrLeaseLost) ||
		!strings.Contains(err.Error(), "changed since revision") || strings.Contains(err.Error(), "another worker") {
		t.Errorf("a change from a stale read: %v, want ErrLeaseLost and a text on the setting", err)
	}
	v, err := versions.Read(t.Context(), h.Backend(), "f")
	if err != nil || v.Current != 2 || len(v.Log) == 0 {
		t.Fatalf("%+v, %v; want version 2", v, err)
	}
	found := false
	for _, l := range v.Log {
		found = found || l.Reason == "canary" && l.By == "op" && l.Current == 2
	}
	if !found {
		t.Errorf("the log %+v does not say who and why", v.Log)
	}
}

func TestABackendWithoutFlowVersions(t *testing.T) {
	h := program{be: struct{ backend.Backend }{memory.New()}}
	if _, err := versions.Read(t.Context(), h.Backend(), "f"); !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("read: %v, want ErrUnsupported", err)
	}
	if err := versions.SetCurrent(t.Context(), h, "f", 1, "op"); !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("set: %v, want ErrUnsupported", err)
	}
}
