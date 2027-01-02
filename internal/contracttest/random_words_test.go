package contracttest

import (
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/internal/shares"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/memory"
)

// Every word that the library says of random orders is true (lives.WordGroup).
func TestEveryWordOfRandomOrdersIsTrue(t *testing.T) { holdWords(t, 2000, false) }

// So it is when the process that runs an order dies now and then.
func TestEveryWordIsTrueAfterAProcessDied(t *testing.T) { holdWords(t, 1000, true) }

// holdWords plays n lives of each group of its share (WF_PART), which must have come to each of
// its stories. Where the full number is played apart (task test:words) this is the run with the
// race detector, which plays a few of each.
func holdWords(t *testing.T, n int64, deaths bool) {
	if os.Getenv("WF_LIVES") == "apart" {
		n = wordsWithRace
	}
	share := shareOf(t)
	mine := 0
	for i, g := range lives.WordGroups {
		if deaths {
			i += len(lives.WordGroups)
		}
		if !share.Has(i) {
			continue
		}
		mine++
		t.Run(g.Name, func(t *testing.T) {
			t.Parallel()
			liveMany(t, n, 1000, g.Needs(deaths), func(t testing.TB, _ journal.InlineStore, run workflow.RunID, seed int64) lives.Life {
				return g.Words(t, wordStore(deaths), run, seed)
			})
		})
	}
	if mine == 0 {
		t.Fatal("the share has no group")
	}
	t.Logf("%d of the %d groups are of this share", mine, len(lives.WordGroups))
}

// wordStore is an empty store on package memory for one life. With deaths the process that runs the order may die.
func wordStore(deaths bool) lives.WordStore {
	clk := &lives.Clock{}
	db := memory.New(memory.WithClock(clk))
	st := lives.WordStore{InlineStore: db.Inline(), Clock: clk, Prune: func(before time.Time, n int) error {
		_, err := db.Prune(bg, backend.PruneRequest{Before: before, N: n})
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
	return st
}

// A chain of runs that stands as changed meets whatever an operator may do to any of its runs: what
// undo gave back is built on by nobody, and given back by nobody again (lives.Changed).
func TestEveryWordOfAChangedRunIsTrue(t *testing.T) {
	t.Parallel()
	if share := shareOf(t); !share.Has(0) {
		t.Skip("another share plays them")
	}
	liveMany(t, 6000, 1000, lives.ChangedStories(), func(t testing.TB, _ journal.InlineStore, run workflow.RunID, seed int64) lives.Life {
		clk := &lives.Clock{}
		db := memory.New(memory.WithClock(clk))
		st := lives.WordStore{InlineStore: db.Inline(), Clock: clk, Prune: func(before time.Time, n int) error {
			_, err := db.Prune(bg, backend.PruneRequest{Before: before, N: n})
			return err
		}}
		st.Cancel = func(run workflow.RunID) error {
			_, err := db.Cancel(bg, run)
			return err
		}
		st.Move = func(run workflow.RunID, version int) error { return db.Move(bg, run, version) }
		return lives.Changed(t, st, run, seed)
	})
}

// An undo that takes days is finished, whenever old runs are pruned meanwhile, and once it is over the order is
// deleted like any other (lives.PrunedUndo).
func TestNoPruneCutsAnUndoShort(t *testing.T) {
	t.Parallel()
	liveMany(t, 4000, 1000, lives.PrunedUndoStories(), func(t testing.TB, _ journal.InlineStore, run workflow.RunID, seed int64) lives.Life {
		return lives.PrunedUndo(t, wordStore(false), run, seed)
	})
}

// wordsWithRace is how many lives of a group the run with the race detector plays. They are not
// all: the full run plays the full number in the jobs of task test:words.
const wordsWithRace = 200

func shareOf(t *testing.T) shares.Share {
	t.Helper()
	share, err := shares.Env()
	if err != nil {
		t.Fatal(err)
	}
	return share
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
	table := 0
	if deaths {
		table = 1
	}
	if share := shareOf(t); !share.Has(table) {
		t.Skip("another share plays this table")
	}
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

// A call that tells several runs something, and runs again with its list in another order or with a
// shorter one, tells each of them once (lives.Tells).
func TestACallThatTellsSeveralRunsTellsEachOnce(t *testing.T) {
	t.Parallel()
	liveMany(t, 4000, 1000, lives.TellStories(), func(t testing.TB, _ journal.InlineStore, run workflow.RunID, seed int64) lives.Life {
		clk := &lives.Clock{}
		db := memory.New(memory.WithClock(clk))
		st := lives.WordStore{InlineStore: db.Inline(), Clock: clk, Cancel: func(run workflow.RunID) error {
			_, err := db.Cancel(bg, run)
			return err
		}}
		st.Forget = st.InlineStore.(interface{ Forget() }).Forget
		return lives.Tells(t, st, history.Of(engine.New(db, engine.Clock(clk))), run, seed)
	})
}

// A payment is made again by another child, and one of the two is undone alone: the order goes on over
// the charge that stands, and never over the one that is back (lives.Replaced).
func TestAnUndoOfAReplacedChildSpeaksOfNoOther(t *testing.T) {
	t.Parallel()
	liveMany(t, 3000, 1000, lives.ReplacedStories(), func(t testing.TB, _ journal.InlineStore, run workflow.RunID, seed int64) lives.Life {
		clk := &lives.Clock{}
		return lives.Replaced(t, lives.WordStore{InlineStore: memory.New(memory.WithClock(clk)).Inline(), Clock: clk}, run, seed)
	})
}
