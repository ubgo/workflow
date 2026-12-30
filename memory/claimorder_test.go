package memory_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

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
		cs, _, err := be.Claim(ctx, backend.ClaimRequest{Node: "n", Max: max, Lease: time.Minute, LiveWithin: time.Hour, Holds: []string{"codec:json"},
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
