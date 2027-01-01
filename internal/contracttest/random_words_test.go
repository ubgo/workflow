package contracttest

import (
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/memory"
)

// Every word that the library says of random orders is true (lives.WordGroup).
func TestEveryWordOfRandomOrdersIsTrue(t *testing.T) { holdWords(t, 2000, false) }

// So it is when the process that runs an order dies now and then.
func TestEveryWordIsTrueAfterAProcessDied(t *testing.T) { holdWords(t, 1000, true) }

// holdWords plays n lives of each group. Every group must have come to each of its stories, also
// when the full number is played apart (task test:lives) and this is the run with the race
// detector, which plays half of them.
func holdWords(t *testing.T, n int64, deaths bool) {
	if os.Getenv("WF_LIVES") == "apart" {
		n /= 2
	}
	for _, g := range lives.WordGroups {
		t.Run(g.Name, func(t *testing.T) {
			t.Parallel()
			liveMany(t, n, min(n, 1000), g.Needs(deaths), func(t testing.TB, _ journal.InlineStore, run workflow.RunID, seed int64) lives.Life {
				clk := &lives.Clock{}
				db := memory.New(memory.WithClock(clk))
				st := lives.WordStore{InlineStore: db.Inline(), Clock: clk, Prune: func(before time.Time) error {
					_, err := db.Prune(bg, backend.PruneRequest{Before: before, N: 1000})
					return err
				}}
				st.Cancel = func(run workflow.RunID) error {
					_, err := db.Cancel(bg, run)
					return err
				}
				st.Move = func(run workflow.RunID, version int) error { return db.Move(bg, run, version) }
				if deaths {
					st.Forget = st.InlineStore.(interface{ Forget() }).Forget
				}
				return g.Words(t, st, run, seed)
			})
		})
	}
}

// Every wait of a run hears what it must, over resets that drop its signals or not, and gets
// the answer again that it took the last time (lives.Waits).
func TestEveryWaitHearsWhatItMust(t *testing.T) { holdWaits(t, 1600, false) }

// So it is when the process that runs it dies now and then.
func TestEveryWaitHearsWhatItMustAfterAProcessDied(t *testing.T) { holdWaits(t, 1600, true) }

func holdWaits(t *testing.T, n int64, deaths bool) {
	t.Parallel()
	liveMany(t, n, 1000, lives.WaitStories(), func(t testing.TB, _ journal.InlineStore, run workflow.RunID, seed int64) lives.Life {
		clk := &lives.Clock{}
		st := lives.WordStore{InlineStore: memory.New(memory.WithClock(clk)).Inline(), Clock: clk}
		if deaths {
			st.Forget = st.InlineStore.(interface{ Forget() }).Forget
		}
		return lives.Waits(t, st, run, seed)
	})
}

// Two branches that charge at the same time are told apart, whichever begins, ends, fails or is
// started again first (lives.Branches).
func TestBranchesAtOneTimeAreToldApart(t *testing.T) { holdBranches(t, false) }

// So they are when the process that runs them dies now and then.
func TestBranchesAtOneTimeAreToldApartAfterAProcessDied(t *testing.T) { holdBranches(t, true) }

// holdBranches plays the whole table, and with holdWords half of it: the seeds go through it in
// steps, so that half has some of each.
func holdBranches(t *testing.T, deaths bool) {
	t.Parallel()
	n := int64(3888)
	if os.Getenv("WF_LIVES") == "apart" {
		n /= 2
	}
	liveMany(t, n, 1000, lives.BranchStories(), func(t testing.TB, _ journal.InlineStore, run workflow.RunID, seed int64) lives.Life {
		clk := &lives.Clock{}
		st := lives.WordStore{InlineStore: memory.New(memory.WithClock(clk)).Inline(), Clock: clk}
		if deaths {
			st.Forget = st.InlineStore.(interface{ Forget() }).Forget
		}
		return lives.Branches(t, st, run, seed)
	})
}
