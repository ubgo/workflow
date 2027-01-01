//go:build go1.25

package contracttest

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest/lives"
)

// A run with branches comes to its end on its own, however slow a codec that opens, a store
// that reads, an Observer, an action or a branch is: no next try is forgotten, and no run stops as
// changed for a slow host (lives.SlowBranches). The graces pass in a bubble, so they take no time.
func TestARunWithSlowBranchesForgetsNothing(t *testing.T) {
	t.Parallel()
	if share := shareOf(t); !share.Has(0) {
		t.Skip("another share plays them")
	}
	var all lives.Tally
	for seed := range int64(7000) {
		synctest.Test(t, func(t *testing.T) {
			all.Add(lives.SlowBranches(t, journal.NewMemoryJournal(), "o", seed, 5*time.Second, lives.SlowPoints()))
			over, cancel := context.WithTimeout(t.Context(), time.Minute) // the watchers of a pass see its end at their next tick
			defer cancel()
			<-over.Done()
		})
	}
	all.Report(t, lives.SlowStories(lives.SlowPoints()))
}

// So it is when the store that saves is slow, or the clock, or the codec that seals. Those hold the lock of the pass, which no
// bubble can wait for, so here the graces are real and short, and the lives few.
func TestARunWithASlowStoreForgetsNothing(t *testing.T) {
	t.Parallel()
	if share := shareOf(t); !share.Has(1) {
		t.Skip("another share plays them")
	}
	lived := make(chan lives.Life)
	const players, each = 16, 10
	for p := range int64(players) {
		go func() {
			for i := range int64(each) {
				lived <- lives.SlowBranches(t, journal.NewMemoryJournal(), "o", p*each+i, 200*time.Millisecond, lives.SlowLockedPoints())
			}
		}()
	}
	var all lives.Tally
	for range players * each {
		all.Add(<-lived)
	}
	all.Report(t, lives.SlowStories(lives.SlowLockedPoints()))
}
