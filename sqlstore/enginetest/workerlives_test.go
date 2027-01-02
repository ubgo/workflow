package enginetest_test

import (
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow/internal/crew"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// Workers play the lives of their memory tests on a SQL store, each life in a store of its own. Time is real here,
// so there are few of them, side by side. What they come to is as true as in memory: whatever somebody does at any
// call of the store (lives.InsideWorkers), when two things come close together (lives.Moments), and when
// operators reset an order (lives.Repairs).
func TestWorkersPlayLivesOnSQL(t *testing.T) {
	const grace, lease, unit = 3 * time.Second, 10 * time.Second, 100 * time.Millisecond
	kinds := []struct {
		name    string
		lives   int
		stories []string
		play    func(t *testing.T, c *crew.Crew, st lives.WordStore, seed int64) lives.Life
	}{
		{"acts at any call", 16, lives.InsideSQLStories(), func(t *testing.T, c *crew.Crew, st lives.WordStore, seed int64) lives.Life {
			return lives.InsideWorkers(t, st, seed, grace, c.Inside)
		}},
		{"two at one moment", 32, append(lives.MomentSQLStories(), crew.StoryRefused), func(t *testing.T, c *crew.Crew, st lives.WordStore, seed int64) lives.Life {
			return lives.Moments(t, st, seed, unit, c.Moments)
		}},
		{"resets", 32, append(lives.RepairSQLStories(), crew.StoryRefused), func(t *testing.T, c *crew.Crew, st lives.WordStore, seed int64) lives.Life {
			return lives.Repairs(t, st, seed, unit, c.Repairs)
		}},
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for _, kind := range kinds {
			t.Run(kind.name, func(t *testing.T) {
				var all lives.Tally
				var mu sync.Mutex // guards all
				t.Run("lives", func(t *testing.T) {
					for seed := range int64(kind.lives) {
						t.Run("", func(t *testing.T) {
							t.Parallel()
							s := e.Open(t, e.Loc(t))
							c := crew.New(t, s.Backend(), grace, lease)
							if seed%4 == 0 { // each of them waits for two leases
								c.Hangs()
							}
							life := kind.play(t, c, c.Words(throughBackend{s, s.Backend(), &sync.Map{}}), seed)
							c.GoHome()
							life.Count[crew.StoryRefused] += int(c.Refused())
							mu.Lock()
							defer mu.Unlock()
							all.Add(life)
						})
					}
				})
				all.Report(t, kind.stories)
			})
		}
	})
}
