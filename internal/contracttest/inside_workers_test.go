//go:build go1.25

package contracttest

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ubgo/workflow/internal/crew"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/memory"
)

// Workers play an order while somebody else acts at any call of their backend: at a claim, a renewal, a
// save, and the write that gives a run back. An operator resets or cancels a child, the order is cancelled, or
// the worker dies there and another one goes on. A charge at work is not made again while no worker dies, the
// order comes to its end, and what it heard of its children is what they came to (lives.InsideWorkers).
func TestActsAtAnyCallOfAWorkerChangeNothingElse(t *testing.T) {
	t.Parallel()
	if share := shareOf(t); !share.Has(3) {
		t.Skip("another share plays them")
	}
	const grace = 5 * time.Second
	var all lives.Tally
	for seed := range int64(6000) {
		synctest.Test(t, func(t *testing.T) {
			db := memory.New()
			c := crew.New(t, db, grace, 2*grace)
			life := lives.InsideWorkers(t, c.Words(db.Inline()), seed, grace, c.Inside)
			synctest.Wait() // nobody is in the middle of an act
			c.GoHome()
			untilAllSaw(t)
			all.Add(life)
		})
	}
	all.Report(t, lives.InsideWorkerStories())
}

// untilAllSaw waits until nothing of a life is left in its bubble: the watchers of a pass see its end at their next
// tick, and a try that was cut off goes on for a while.
func untilAllSaw(t *testing.T) {
	over, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	<-over.Done()
}
