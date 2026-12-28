package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
)

// Idle on a fake clock never misses the loop's step: the step that ends
// between Idle's wake and its wait still wakes it (a lost wakeup hung Idle
// about once in six calls under -race with a schedule).
func TestIdleNoLostWakeup(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("idle-race")
	w := r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	for i := range 20000 {
		ctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
		err := w.Idle(ctx)
		cancel()
		if err != nil {
			t.Fatalf("Idle call %d: %v", i, err)
		}
	}
}
