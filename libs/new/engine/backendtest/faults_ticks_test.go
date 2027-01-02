package backendtest_test

import (
	"time"

	"github.com/ubgo/workflow/engine/backend"
)

var tickFaults = []fault{
	{"the run of a tick is not due", []string{"ticks/the-run-of-a-schedule-ends"}, newRun(func(r *backend.NewRun) {
		if !r.Tick.IsZero() {
			r.DueAt = r.Tick.Add(24 * time.Hour)
		}
	})},
}
