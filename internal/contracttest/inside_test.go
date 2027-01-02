//go:build go1.25

package contracttest

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ubgo/workflow/journal/journaltest/lives"
)

// Whatever somebody else does in the middle of a pass of an order, at whichever call of its store, a
// charge at work is not made again while no process dies, the order comes to its end by itself, and what it heard
// of its children is what they came to (lives.Inside). The graces pass in a bubble, so they take no time.
func TestActsInsideAPassChangeNothingElse(t *testing.T) {
	t.Parallel()
	if share := shareOf(t); !share.Has(2) {
		t.Skip("another share plays them")
	}
	var all lives.Tally
	for seed := range int64(10000) {
		synctest.Test(t, func(t *testing.T) {
			all.Add(lives.Inside(t, wordStore(true), "o", seed, 5*time.Second))
			over, cancel := context.WithTimeout(t.Context(), time.Minute) // the watchers of a pass see its end at their next tick
			defer cancel()
			<-over.Done()
		})
	}
	all.Report(t, lives.InsideStories())
}
