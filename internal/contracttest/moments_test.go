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

// Two things come at one moment: the end of a child and the end of its time, a late child and the next round of its
// order, a prune and a start under the same key, another release and a charge at work. Workers play it on a clock
// of its own, where such a moment is exact (lives.Moments).
func TestTwoThingsAtOneMoment(t *testing.T) {
	t.Parallel()
	if share := shareOf(t); !share.Has(1) {
		t.Skip("another share plays them")
	}
	const grace = 5 * time.Second
	var all lives.Tally
	for seed := range int64(4000) {
		synctest.Test(t, func(t *testing.T) {
			db := memory.New()
			c := crew.New(t, db, grace, 2*grace)
			life := lives.Moments(t, c.Words(db.Inline()), seed, time.Second, c.Moments)
			synctest.Wait()
			c.GoHome()
			synctest.Wait() // the tries that were cut off are over too
			all.Add(life)
		})
	}
	all.Report(t, lives.MomentStories())
}
