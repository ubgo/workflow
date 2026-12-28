package admin

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
)

// A bulk action counts a run the backend refused on its own account and
// goes on; an outage or a done ctx stops it with the error, not as a
// refusal of every remaining run.
func TestApplyStopsOnOutage(t *testing.T) {
	ids := []workflow.RunID{"r_1", "r_2", "r_3", "r_4"}
	down := errors.New("connection refused")
	answers := map[workflow.RunID]error{"r_2": workflow.ErrRunEnded, "r_3": down}
	var called []workflow.RunID
	b, err := apply(context.Background(), ids, func(id workflow.RunID) error {
		called = append(called, id)
		return answers[id]
	})
	if !errors.Is(err, down) || b.Changed != 1 || b.Failed != 1 || len(called) != 3 {
		t.Fatalf("outage: %+v %v called %v", b, err, called)
	}

	ctx, cancel := context.WithCancel(context.Background())
	called = nil
	b, err = apply(ctx, ids, func(id workflow.RunID) error {
		called = append(called, id)
		cancel()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) || b.Failed != 0 || len(called) != 1 {
		t.Fatalf("done ctx: %+v %v called %v", b, err, called)
	}

	// A ctx done after a run that succeeded stops before the next call.
	ctx, cancel = context.WithCancel(context.Background())
	called = nil
	b, err = apply(ctx, ids, func(id workflow.RunID) error {
		called = append(called, id)
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) || b.Changed != 1 || len(called) != 1 {
		t.Fatalf("done ctx after a change: %+v %v called %v", b, err, called)
	}

	b, err = apply(context.Background(), ids, func(id workflow.RunID) error {
		if id == "r_1" {
			return workflow.ErrNotFound
		}
		return nil
	})
	if err != nil || b.Changed != 3 || b.Failed != 1 || b.Matched != 4 {
		t.Fatalf("refusals: %+v %v", b, err)
	}
}

// The UI's address relative to a request for the mount prefix itself.
func TestBareUILocation(t *testing.T) {
	for in, want := range map[string]string{
		"/admin":      "./admin/ui/",
		"/ops/a:b":    "./a:b/ui/",
		"/ops/admin/": "./ui/",
		"/admin?x=1":  "./admin/ui/",
		"not a path":  "./ui/",
	} {
		if got := bareUILocation(in); got != want {
			t.Errorf("bareUILocation(%q) = %q, want %q", in, got, want)
		}
	}
}
