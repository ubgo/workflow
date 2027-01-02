//go:build go1.25

package contracttest

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/ubgo/workflow/internal/crew"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/memory"
)

// Operators reset an order from any of its calls, with new keys, dropped signals or a plan that they saw, while workers
// play it, die, and wait for a slow store. One of its actions starts a job, and asks again when the start failed or
// its answer was lost (lives.Repairs).
func TestResetsUnderWorkersRepeatOnlyWhatTheyName(t *testing.T) {
	t.Parallel()
	if share := shareOf(t); !share.Has(2) {
		t.Skip("another share plays them")
	}
	const grace = 5 * time.Second
	var all lives.Tally
	for seed := range int64(4000) {
		synctest.Test(t, func(t *testing.T) {
			db := memory.New()
			c := crew.New(t, db, grace, 2*grace)
			life := lives.Repairs(t, c.Words(db.Inline()), seed, time.Second, c.Repairs)
			synctest.Wait()
			c.GoHome()
			untilAllSaw(t)
			all.Add(life)
		})
	}
	all.Report(t, append(lives.RepairStories(), lives.WatcherStories()...))
}
