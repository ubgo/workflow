package memory_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// A list of no runs is empty, as on SQL, also when the count asked for is below 0.
func TestLiveOfNoRoomIsEmpty(t *testing.T) {
	be := memory.New()
	nr := backend.NewRun{ID: journal.NewRunID(), Flow: "f", Version: 1, Instance: journal.NewInstanceID(), Input: []byte(`{}`)}
	if _, err := be.Create(t.Context(), nr); err != nil {
		t.Fatal(err)
	}
	for n, want := range map[int]int{-1: 0, 0: 0, 1: 1, 2: 1} {
		if ids, err := be.Live(t.Context(), "f", 1, n); err != nil || len(ids) != want {
			t.Errorf("Live of %d: %v, %v; want %d", n, ids, err, want)
		}
	}
}

// One claim ends at most 16 dead workers' cancelled runs, those whose lease ran
// out first, as the SQL backend does, so the two answer alike.
func TestAClaimEndsSixteenDeadRuns(t *testing.T) {
	ctx := context.Background()
	fk := clock.NewFake(time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(fk))
	claim := func(max int, flow string) ([]backend.Claimed, []journal.Change) {
		cs, ch, err := be.Claim(ctx, backend.ClaimRequest{Node: "n", Max: max, Lease: time.Minute, LiveWithin: time.Hour,
			Flows: map[string]backend.ServedFlow{flow: {Versions: []backend.ServedVersion{{Version: 1}}}}})
		if err != nil {
			t.Fatal(err)
		}
		return cs, ch
	}
	place := map[workflow.RunID]int{} // in the order their leases end
	for i := range 20 {
		id := workflow.RunID(fmt.Sprintf("r_%02d", 99-i))
		if _, err := be.Create(ctx, backend.NewRun{ID: id, Flow: "f", Instance: journal.NewInstanceID(), Version: 1, Input: []byte(`{}`), InputFP: "sha256:x", Codec: "json", KeyHash: "sha256"}); err != nil {
			t.Fatal(err)
		}
		if cs, _ := claim(1, "f"); len(cs) != 1 || cs[0].Row.ID != id {
			t.Fatalf("claimed %+v, want %s", cs, id)
		}
		if _, err := be.Cancel(ctx, id); err != nil {
			t.Fatal(err)
		}
		place[id] = i
		fk.Advance(time.Second)
	}
	fk.Advance(2 * time.Minute)
	for _, want := range []int{16, 4, 0} {
		_, changes := claim(0, "other")
		if len(changes) != want {
			t.Fatalf("a claim ended %d dead runs, want %d", len(changes), want)
		}
		for _, c := range changes {
			if first := want == 16; (place[c.Run] < 16) != first {
				t.Errorf("%s ended out of turn", c.Run)
			}
		}
	}
}

// Runs started at one instant of a fake clock are claimed in the order they
// were started, and a run whose worker died takes its place by the end of that
// worker's lease, as on the SQL backend.
func TestAClaimTakesTheOldestFirst(t *testing.T) {
	ctx := context.Background()
	fk := clock.NewFake(time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(fk))
	start := func(n int) (ids []workflow.RunID) {
		for range n {
			id := journal.NewRunID()
			if _, err := be.Create(ctx, backend.NewRun{ID: id, Flow: "f", Instance: journal.NewInstanceID(), Version: 1, Input: []byte(`{}`), InputFP: "sha256:x", Codec: "json", KeyHash: "sha256"}); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		return ids
	}
	claim := func(max int) (ids []workflow.RunID) {
		cs, _, err := be.Claim(ctx, backend.ClaimRequest{Node: "n", Max: max, Lease: time.Minute, LiveWithin: time.Hour,
			Flows: map[string]backend.ServedFlow{"f": {Versions: []backend.ServedVersion{{Version: 1}}}}})
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range cs {
			ids = append(ids, c.Row.ID)
		}
		return ids
	}
	dead := start(1)
	if got := claim(1); !slices.Equal(got, dead) {
		t.Fatalf("claimed %v, want %v", got, dead)
	}
	fk.Advance(30 * time.Second)
	early := start(8)
	fk.Advance(31 * time.Second) // the lease ended a second ago
	late := start(8)
	if got, want := claim(20), slices.Concat(early, dead, late); !slices.Equal(got, want) {
		t.Fatalf("claimed %v, want %v", got, want)
	}
}

// A nil clock is the option not given: the backend has the wall clock.
func TestANilClockIsNoClockGiven(t *testing.T) {
	before := time.Now()
	now, err := memory.New(memory.WithClock(nil)).Now(t.Context())
	if err != nil || now.Before(before) || now.After(time.Now()) {
		t.Errorf("the time is %v, %v; want that of the wall clock", now, err)
	}
}

// A host that asks for a slot of the empty limit key gets a no. A run refused for it would
// wait for no limit, and a worker would claim it again at once, for ever.
func TestAdmitRefusesAnEmptyLimitKey(t *testing.T) {
	be := memory.New()
	nr := backend.NewRun{ID: journal.NewRunID(), Flow: "f", Version: 1, Instance: journal.NewInstanceID(), Input: []byte(`{}`)}
	if _, err := be.Create(t.Context(), nr); err != nil {
		t.Fatal(err)
	}
	cs, _, err := be.Claim(t.Context(), backend.ClaimRequest{Node: "n", Max: 1, Lease: time.Minute, LiveWithin: time.Hour,
		Flows: map[string]backend.ServedFlow{"f": {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(cs) != 1 {
		t.Fatalf("claimed %d, %v", len(cs), err)
	}
	ok, _, err := be.Admit(t.Context(), backend.Admission{Run: nr.ID, Lease: cs[0].Lease, Pin: cs[0].Row.Pin, Keys: []journal.LimitKey{{Max: 0}}})
	if ok || !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("Admit of an empty key: %v, %v; want ErrMisuse", ok, err)
	}
}
