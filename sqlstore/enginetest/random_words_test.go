package enginetest_test

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// Every word that the library says of random orders over a SQL store is true, also when the
// process that runs an order dies now and then (lives.WordGroup).
func TestEveryWordOfRandomOrdersIsTrue(t *testing.T) {
	const each = 60 // lives of a group
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for _, g := range lives.WordGroups {
			t.Run(g.Name, func(t *testing.T) {
				t.Parallel()
				clk := &lives.Clock{}
				s := e.Open(t, e.Loc(t), sqlstore.WithClock(clk)) // of its own: a prune is of the whole store
				st := lives.WordStore{
					InlineStore: throughBackend{s, s.Backend(), &sync.Map{}},
					Forget:      s.Forget,
					Clock:       clk,
					Move: func(run workflow.RunID, version int) error {
						return s.Backend().Move(context.Background(), run, version)
					},
					Prune: func(before time.Time) error {
						_, err := s.Backend().Prune(context.Background(), backend.PruneRequest{Before: before, N: 1000})
						return err
					},
				}
				var all lives.Tally
				for seed := range int64(each) {
					all.Add(g.Words(t, st, workflow.RunID("w"+strconv.FormatInt(seed, 10)), seed))
				}
				all.Report(t, []string{"reset", "a process died"})
			})
		}
	})
}
