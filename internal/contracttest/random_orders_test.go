package contracttest

import (
	"os"
	"strconv"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest/lives"
)

// liveMany lives n lives on memory journals. WF_LIVES says another number, and
// WF_LIVES_FROM the first seed, so that several processes share many lives. Lives
// fewer than enough need not come to every story.
func liveMany(t *testing.T, n, enough int64, stories []string, live func(testing.TB, journal.InlineStore, workflow.RunID, int64) lives.Life) {
	if v, err := strconv.ParseInt(os.Getenv("WF_LIVES"), 10, 64); err == nil {
		n = v
	}
	if n < enough {
		stories = nil
		t.Logf("%d lives, a short form: %d or more have to come to each story", n, enough)
	}
	from, _ := strconv.ParseInt(os.Getenv("WF_LIVES_FROM"), 10, 64)
	var all lives.Tally
	for seed := from; seed < from+n; seed++ {
		all.Add(live(t, journal.NewMemoryJournal(), "o", seed))
	}
	all.Report(t, stories)
}

func TestOrdersNeverChargeTwice(t *testing.T) {
	t.Parallel()
	liveMany(t, 600, 100, lives.OrderStories, lives.Order)
}

// TestOrdersNeverChargeTwiceOverThreeLevels is TestOrdersNeverChargeTwice for a
// payment that has a saga, children and generations of its own.
func TestOrdersNeverChargeTwiceOverThreeLevels(t *testing.T) {
	liveMany(t, 2000, 1000, lives.DeepOrderStories, lives.DeepOrder)
}
