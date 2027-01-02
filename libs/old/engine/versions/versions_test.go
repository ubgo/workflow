package versions_test

import (
	"context"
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

// asked counts the reads of a flow's setting.
type asked struct {
	*memory.Backend
	reads int
}

func (a *asked) FlowVersion(ctx context.Context, op backend.FlowVersionOp) (backend.FlowVersions, error) {
	a.reads++
	return a.Backend.FlowVersion(ctx, op)
}

// A refusal is judged by the setting that was read once, whose workers count by
// their own LiveWithin, here an hour. So it names no time.
func TestARefusalGivesNoTimeOfItsOwn(t *testing.T) {
	be := &asked{Backend: fleet(t)}
	err := versions.SetCurrent(t.Context(), program{be: be}, "f", 22, "op")
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "no running worker") || strings.Contains(err.Error(), "minute") {
		t.Errorf("%v; want ErrMisuse that says no running worker serves it", err)
	}
	if be.reads != 1 {
		t.Errorf("the setting was read %d times, want once", be.reads)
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
	v, err := versions.Read(t.Context(), h.Backend(), "f")
	if err != nil || v.Current != 3 || v.Ramp != 0 || v.RampPct != 0 {
		t.Errorf("%+v, %v; want version 3 and no ramp", v, err)
	} else if l := v.Log[len(v.Log)-1]; l.Current != 3 || l.Ramp != 0 || l.RampPct != 0 {
		t.Errorf("the log says %+v of the end of a ramp, want version 3 and no ramp", l)
	}
	if err := versions.Ramp(t.Context(), h, "f", -1, 0, "op"); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a version below 0: %v, want ErrMisuse", err)
	}
	if again, err := versions.Read(t.Context(), h.Backend(), "f"); err != nil || again.Rev != v.Rev {
		t.Errorf("%+v, %v; want the setting of before the refusal", again, err)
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

// TestAFlowsCtxChangesNoVersion: a change of a flow's versions is not a saved call, so
// with a flow's own Ctx every pass would make it again.
func TestAFlowsCtxChangesNoVersion(t *testing.T) {
	h := program{be: fleet(t)}
	before, err := versions.Read(t.Context(), h.be, "f")
	if err != nil {
		t.Fatal(err)
	}
	for what, change := range map[string]func(ctx context.Context) error{
		"SetCurrent":  func(ctx context.Context) error { return versions.SetCurrent(ctx, h, "f", 3, "op") },
		"Ramp":        func(ctx context.Context) error { return versions.Ramp(ctx, h, "f", 3, 10, "op") },
		"FollowFleet": func(ctx context.Context) error { return versions.FollowFleet(ctx, h, "f", "op") },
	} {
		fl := workflow.Define("deploys-itself", func(ctx workflow.Ctx, _ string) (string, error) {
			if _, err := workflow.Run(ctx, "one", func(context.Context) (int, error) { return 1, nil }); err != nil {
				return "", err
			}
			return "", change(ctx)
		})
		if _, err := workflow.RunInline(t.Context(), fl, ""); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("%s with a flow's Ctx: %v, want ErrMisuse", what, err)
		}
	}
	if got, err := versions.Read(t.Context(), h.be, "f"); err != nil || got.Rev != before.Rev {
		t.Errorf("the setting is at revision %d, %v; want %d still", got.Rev, err, before.Rev)
	}
}

// A forced change makes the row of a flow that has none, so the name is one that every
// backend can keep.
func TestAChangeOfAFlowOfNoNameIsRefused(t *testing.T) {
	h := program{be: fleet(t)}
	for _, flow := range []string{"", "f\x00", "f\xff"} {
		if err := versions.SetCurrent(t.Context(), h, flow, 1, "op", versions.Force()); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("flow %q: %v, want ErrMisuse", flow, err)
		}
	}
}
