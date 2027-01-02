//go:build go1.25

package contracttest

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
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
			c := &crew{t: t, db: db, eng: engine.New(db, engine.StartOnly(), engine.Logger(nil)), grace: grace}
			st := lives.WordStore{InlineStore: db.Inline(), Cancel: func(run workflow.RunID) error {
				_, err := db.Cancel(t.Context(), run)
				return err
			}}
			life := lives.Moments(t, st, seed, func(at func(lives.InsidePoint)) lives.MomentHost {
				c.at = at
				return lives.MomentHost{
					Start: c.order, Release: c.release, Die: c.die, Letter: c.letter, Prune: c.prune,
					Repair: c.reset,
				}
			})
			synctest.Wait()
			c.goHome()
			all.Add(life)
		})
	}
	all.Report(t, lives.MomentStories())
}

func (c *crew) order(fl workflow.Flow[lives.MomentState, lives.MomentState], keep bool) (workflow.RunID, error) {
	opts := []workflow.StartOption{workflow.Key("car")}
	if keep {
		opts = append(opts, workflow.KeepKey())
	}
	h, err := fl.Start(c.t.Context(), c.eng, lives.MomentState{}, opts...)
	return h.Ref().ID, err
}

// release stops the worker as a deploy does, and begins one with these flows beside it.
func (c *crew) release(defs ...workflow.Definition) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.now != nil {
		c.now.stop()
	}
	c.defs = defs
	return c.next()
}

func (c *crew) letter(run workflow.RunID, s workflow.Signal[int], n int) error {
	return workflow.Send(c.t.Context(), c.eng, workflow.RunRef{ID: run}, s, n)
}

func (c *crew) prune() error {
	for {
		n, err := c.eng.Prune(c.t.Context(), time.Now(), 100)
		if n == 0 || err != nil {
			return err
		}
	}
}
