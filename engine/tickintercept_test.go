package engine_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// A schedule's tick passes the start interceptors, which read the library's
// origin (the schedule made the tick's key); a refusal makes that tick start
// nothing, and the next tick still fires.
func TestScheduleTickPassesInterceptors(t *testing.T) {
	var (
		mu     sync.Mutex
		seen   = map[string]bool{} // tick key: read as the library's
		refuse = true
	)
	ic := func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		if r.Flow != "sch-ic" {
			return next(ctx, r)
		}
		mu.Lock()
		seen[r.Key] = workflow.StartOrigin(ctx).FromLibrary()
		no := refuse
		refuse = false
		mu.Unlock()
		if no {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, r)
	}
	r := newFakeRig(t, engine.InterceptStart(ic))
	fl := tickFlow("sch-ic")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	r.fk.Advance(time.Minute)
	r.idle(r.eng)
	if runs := r.runsOf("sch-ic"); len(runs) != 0 {
		t.Fatalf("a refused tick started %d runs", len(runs))
	}
	r.fk.Advance(time.Minute)
	r.idle(r.eng)
	runs := r.runsOf("sch-ic")
	if len(runs) != 1 {
		t.Fatalf("%d runs after a refused tick and a passed one, want 1", len(runs))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 {
		t.Fatalf("the interceptor saw the ticks %v, want 2", seen)
	}
	for key, lib := range seen {
		if !lib {
			t.Errorf("the tick %q reached the interceptor as a direct start", key)
		}
	}
	if !runs[0].LibraryKey || !strings.HasPrefix(runs[0].Source, "schedule:") {
		t.Fatalf("the tick run was written with library key %v and source %q", runs[0].LibraryKey, runs[0].Source)
	}
	if !strings.Contains(r.log.String(), "refused by a start interceptor") {
		t.Fatalf("the refused tick was not logged: %s", r.log.String())
	}
}
