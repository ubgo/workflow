package contracttest

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow/internal/crew"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/memory"
)

// The calls of a worker hang on their way to the store for twice as long as its lease, and another worker takes its
// runs. Then they come through, those too that their worker gave up on, and both work on. Nothing of the late one
// counts: the lives of an order hold as with one worker (lives.Moments, lives.Repairs). Time is real here (crew.Hangs),
// and the lives mostly wait, so many go on at a time.
func TestCallsThatComeLateChangeNothing(t *testing.T) {
	t.Parallel()
	if share := shareOf(t); !share.Has(2) {
		t.Skip("another share plays them")
	}
	const grace, lease, unit = 300 * time.Millisecond, time.Second, 50 * time.Millisecond
	const at, each = 40, 8 // so many lives at a time, and so many after each other
	kinds := map[string]func(st lives.WordStore, c *crew.Crew, seed int64) lives.Life{
		"two at one moment": func(st lives.WordStore, c *crew.Crew, seed int64) lives.Life {
			return lives.Moments(t, st, seed, unit, c.Moments)
		},
		"resets": func(st lives.WordStore, c *crew.Crew, seed int64) lives.Life {
			return lives.Repairs(t, st, seed, unit, c.Repairs)
		},
	}
	var late, refused atomic.Int64
	most := 0
	for name, play := range kinds {
		var all lives.Tally
		var mu sync.Mutex // guards all
		var group sync.WaitGroup
		for first := range int64(at) {
			group.Add(1)
			go func() {
				defer group.Done()
				for n := range int64(each) {
					db := memory.New()
					c := crew.New(t, db, grace, lease)
					c.Hangs()
					life := play(c.Words(db.Inline()), c, first+at*n)
					c.GoHome()
					late.Add(c.Late())
					refused.Add(c.Refused())
					mu.Lock()
					most = max(most, c.MostLost())
					all.Add(life)
					mu.Unlock()
				}
			}()
		}
		group.Wait()
		t.Logf("%s:", name)
		all.Report(t, lives.HangStories())
	}
	t.Logf("%d calls came after their worker had given up on them, and %d writes were refused since another one had the run", late.Load(), refused.Load())
	t.Logf("one call lost %d workers, the most of all", most)
	if late.Load() == 0 || refused.Load() == 0 || most == 0 {
		t.Error("nothing was proven about a late worker")
	}
}
