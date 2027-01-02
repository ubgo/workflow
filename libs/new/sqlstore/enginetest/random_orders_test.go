package enginetest_test

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

var madeID = regexp.MustCompile(`\b[a-z]_[0-9a-f]{16,}\b`)

// story is the log of a life with the ids the library made numbered as they
// came, so that two lives of one seed compare.
func story(log []string) string {
	ids := map[string]string{}
	return madeID.ReplaceAllStringFunc(strings.Join(log, "\n"), func(id string) string {
		if ids[id] == "" {
			ids[id] = "#" + strconv.Itoa(len(ids)+1)
		}
		return ids[id]
	})
}

// throughBackend is a store whose operator works the way an engine's does:
// takes the run's lease, resets it, or gives it back, through the backend.
type throughBackend struct {
	*sqlstore.Store
	be   *sqlstore.Backend
	held *sync.Map // run: the operator's lease
}

func (b throughBackend) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if !req.Operator || req.Undone != nil { // the mark of an undo takes no lease, and only the store writes it
		return b.Store.Begin(ctx, req)
	}
	lease, err := b.be.AcquireForOperator(ctx, req.Run)
	b.held.Store(req.Run, lease)
	return journal.Begun{Lease: lease}, err
}

func (b throughBackend) Reset(ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	return b.be.Reset(ctx, run, lease, req)
}

func (b throughBackend) Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if l, _ := b.held.Load(s.Run); s.Abandon && l == lease {
		return b.be.Settle(ctx, lease, s)
	}
	return b.Store.Settle(ctx, lease, s)
}

// TestOrdersNeverChargeTwice: no life of an order over a SQL store charges twice, ships on
// a refunded payment or leaves an operator without a way on, and each goes just
// as it does on the memory journal. WF_LIVES and WF_LIVES_FROM choose the lives.
func TestOrdersNeverChargeTwice(t *testing.T) {
	compareLives(t, 200, lives.OrderStories, "o", lives.Order)
}

// TestOrdersNeverChargeTwiceOverThreeLevels is TestOrdersNeverChargeTwice for a
// payment that has a saga, children and generations of its own.
func TestOrdersNeverChargeTwiceOverThreeLevels(t *testing.T) {
	compareLives(t, 300, lives.DeepOrderStories, "t", lives.DeepOrder)
}

// compareLives lives n lives on each engine and on a memory journal, and
// reports each fault, each difference, and each story that no life had. The run
// of a life is prefix and its seed, so many lives share a store.
func compareLives(t *testing.T, n int64, stories []string, prefix string, live func(testing.TB, journal.InlineStore, workflow.RunID, int64) lives.Life) {
	const workers = 8
	if os.Getenv("WF_LIVES") == "apart" {
		t.Skip("task test:lives runs them apart")
	}
	if v, err := strconv.ParseInt(os.Getenv("WF_LIVES"), 10, 64); err == nil {
		n = v
	}
	if n < 100 { // too few to come to each of them
		stories = nil
	}
	from, _ := strconv.ParseInt(os.Getenv("WF_LIVES_FROM"), 10, 64)
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		s := e.Open(t, e.Loc(t))
		st := throughBackend{s, s.Backend(), &sync.Map{}}
		var (
			mu  sync.Mutex
			all lives.Tally
		)
		t.Run("lives", func(t *testing.T) { // it ends when all its workers have
			for w := range int64(workers) {
				t.Run(strconv.FormatInt(w, 10), func(t *testing.T) {
					t.Parallel()
					for seed := from + w; seed < from+n; seed += workers {
						run := workflow.RunID(prefix + strconv.FormatInt(seed, 10))
						got, want := live(t, st, run, seed), live(t, journal.NewMemoryJournal(), run, seed)
						if a, b := story(got.Log), story(want.Log); a != b {
							got.Faults["another life"] = fmt.Sprintf("seed %d goes this way:\n%s\nand on the memory journal:\n%s", seed, a, b)
							got.Count["another life"]++
						}
						mu.Lock()
						all.Add(got)
						mu.Unlock()
					}
				})
			}
		})
		all.Report(t, stories)
	})
}
