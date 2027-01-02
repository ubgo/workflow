package enginetest_test

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// Every word that the library says of random orders over a SQL store is true, also when the
// process that runs an order dies now and then (lives.WordGroup).
func TestEveryWordOfRandomOrdersIsTrue(t *testing.T) {
	const each = 60 // lives of a group
	// The last fifteen are of seeds after every table that names orders of one generation only:
	// in some groups no other order goes on as a second generation.
	const first, after = each - 15, 500
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for _, g := range lives.WordGroups {
			t.Run(g.Name, func(t *testing.T) {
				t.Parallel()
				clk := &lives.Clock{}
				s := e.Open(t, e.Loc(t), sqlstore.WithClock(clk)) // of its own: a prune is of the whole store
				st := wordStore(s, clk)
				var all lives.Tally
				for seed := range int64(each) {
					if seed >= first {
						seed += after
					}
					all.Add(g.Words(t, st, workflow.RunID("w"+strconv.FormatInt(seed, 10)), seed))
				}
				all.Report(t, append([]string{"reset", "a process died", "a new generation"}, g.OnSQL...))
			})
		}
	})
}

// wordStore is the SQL store as the lives need it.
func wordStore(s *sqlstore.Store, clk *lives.Clock) lives.WordStore {
	return lives.WordStore{
		InlineStore: throughBackend{s, s.Backend(), &sync.Map{}},
		Forget:      s.Forget,
		Clock:       clk,
		Cancel: func(run workflow.RunID) error {
			_, err := s.Backend().Cancel(context.Background(), run)
			return err
		},
		Move: func(run workflow.RunID, version int) error {
			return s.Backend().Move(context.Background(), run, version)
		},
		Prune: func(before time.Time, n int) error {
			_, err := s.Backend().Prune(context.Background(), backend.PruneRequest{Before: before, N: n})
			return err
		},
	}
}

// Whatever an operator does to a chain of runs that stands as changed, what undo gave back is built
// on by nobody, and given back by nobody again (lives.Changed).
func TestEveryWordOfAChangedRunIsTrue(t *testing.T) {
	const each = 1000
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		t.Parallel()
		clk := &lives.Clock{}
		st := wordStore(e.Open(t, e.Loc(t), sqlstore.WithClock(clk)), clk)
		var all lives.Tally
		for seed := range int64(each) {
			all.Add(lives.Changed(t, st, workflow.RunID("c"+strconv.FormatInt(seed, 10)), seed))
		}
		all.Report(t, lives.ChangedStories())
	})
}

// An undo that takes days is finished, whenever old runs are pruned meanwhile, and once it is over the order is
// deleted like any other (lives.PrunedUndo).
func TestNoPruneCutsAnUndoShort(t *testing.T) {
	const each = 300
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		t.Parallel()
		clk := &lives.Clock{}
		st := wordStore(e.Open(t, e.Loc(t), sqlstore.WithClock(clk)), clk) // of its own: a prune is of the whole store
		var all lives.Tally
		for seed := range int64(each) {
			all.Add(lives.PrunedUndo(t, st, workflow.RunID("p"+strconv.FormatInt(seed, 10)), seed))
		}
		all.Report(t, lives.PrunedUndoStories())
	})
}

// Every wait of a run over a SQL store hears what it must, over resets and deaths of its
// process (lives.Waits).
func TestEveryWaitHearsWhatItMust(t *testing.T) {
	const each = 400
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		t.Parallel()
		clk := &lives.Clock{}
		s := e.Open(t, e.Loc(t), sqlstore.WithClock(clk))
		st := lives.WordStore{InlineStore: throughBackend{s, s.Backend(), &sync.Map{}}, Forget: s.Forget, Clock: clk}
		var all lives.Tally
		for seed := range int64(each) {
			all.Add(lives.Waits(t, st, workflow.RunID("w"+strconv.FormatInt(seed, 10)), seed))
		}
		all.Report(t, append(lives.WaitStories(), "a process died"))
	})
}

// Two branches that charge at the same time are told apart on each engine too, also after a
// dead process (lives.Branches).
func TestBranchesAtOneTimeAreToldApart(t *testing.T) {
	const each = 300
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		clk := &lives.Clock{}
		s := e.Open(t, e.Loc(t), sqlstore.WithClock(clk))
		st := lives.WordStore{InlineStore: throughBackend{s, s.Backend(), &sync.Map{}}, Forget: s.Forget, Clock: clk}
		var all lives.Tally
		for seed := range int64(each) {
			all.Add(lives.Branches(t, st, workflow.RunID("b"+strconv.FormatInt(seed, 10)), seed))
		}
		all.Report(t, []string{"two charges at work at one time", "a process died", "a reset kept the charge of the other branch", "undone at the end"})
	})
}

// A call that tells several runs something tells each of them once on each engine too, however
// often it runs and in whatever order (lives.Tells).
func TestACallThatTellsSeveralRunsTellsEachOnce(t *testing.T) {
	const each = 300
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		t.Parallel()
		clk := &lives.Clock{}
		s := e.Open(t, e.Loc(t), sqlstore.WithClock(clk))
		st, host := wordStore(s, clk), history.Of(engine.New(s.Backend(), engine.Clock(clk)))
		var all lives.Tally
		for seed := range int64(each) {
			all.Add(lives.Tells(t, st, host, workflow.RunID("t"+strconv.FormatInt(seed, 10)), seed))
		}
		all.Report(t, lives.TellStories())
	})
}

// What an undo did to one child is said of no other that had its place, on each engine too
// (lives.Replaced).
func TestAnUndoOfAReplacedChildSpeaksOfNoOther(t *testing.T) {
	const each = 300
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		t.Parallel()
		clk := &lives.Clock{}
		st := wordStore(e.Open(t, e.Loc(t), sqlstore.WithClock(clk)), clk)
		var all lives.Tally
		for seed := range int64(each) {
			all.Add(lives.Replaced(t, st, workflow.RunID("r"+strconv.FormatInt(seed, 10)), seed))
		}
		all.Report(t, lives.ReplacedStories())
	})
}
