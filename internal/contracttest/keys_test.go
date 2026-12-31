package contracttest

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Two different runs share one CallKey when RunInline is called inside a call.
func TestKeysOfARunInsideACall(t *testing.T) {
	var keys []string
	job := func(n string) workflow.Flow[int, int] {
		return workflow.Define(n, func(ctx workflow.Ctx, _ int) (int, error) {
			k, _ := workflow.CallKey(ctx)
			keys = append(keys, k)
			return 0, nil
		})
	}
	outer := workflow.Define("outer", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "both", func(c context.Context) (int, error) {
			_, e1 := workflow.RunInline(c, job("mail"), 1)
			_, e2 := workflow.RunInline(c, job("charge"), 1)
			return 0, errors.Join(e1, e2)
		})
	})
	_, err := workflow.RunInline(bg, outer, 0)
	if err != nil || keys[0] == keys[1] {
		t.Fatalf("two runs' bodies share one key: %v %v", keys, err)
	}
}

// turns lets the calls of n branches end one at a time, in an order drawn anew
// at each: no call ends until every branch is in one or has ended.
type turns struct {
	mu   sync.Mutex
	left int             // branches that have not ended
	in   []chan struct{} // the calls that wait, one per branch
}

func newTurns(n int) *turns { return &turns{left: n} }

// wait returns when it is this call's turn; ended runs before the next one's.
func (t *turns) wait(ended func()) {
	mine := make(chan struct{})
	t.mu.Lock()
	t.in = append(t.in, mine)
	t.next()
	t.mu.Unlock()
	<-mine
	ended()
}

func (t *turns) leave() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.left--
	t.next()
}

// next (t.mu held) ends one call when no branch is on its way to one.
func (t *turns) next() {
	if t.left == 0 || len(t.in) < t.left {
		return
	}
	i := rand.IntN(len(t.in))
	close(t.in[i])
	t.in = slices.Delete(t.in, i, i+1)
}

// Branches finish in another order each time, and no key follows that order. Two
// of them fail: the run names the failed call that was saved first, whichever it
// is, so a reset from there runs both again.
func TestKeysDoNotFollowTheFinishOrder(t *testing.T) {
	const runs = 200
	seen, orders := map[string]bool{}, map[string]bool{}
	for range runs {
		down := true
		finished, given := make(chan string, 24), &sync.Map{}
		fl := workflow.Define("fan", func(ctx workflow.Ctx, _ int) (int, error) {
			var fs []*workflow.Future[int]
			turn := newTurns(4)
			for b := range 4 {
				fs = append(fs, workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
					defer turn.leave()
					for s := range 3 {
						id := fmt.Sprintf("b%d-s%d", b, s)
						if _, err := workflow.Run(ctx, id, func(ctx context.Context) (string, error) {
							_, _ = teller{given}.Run(ctx, id)
							turn.wait(func() { finished <- id })
							if down && s == 2 && b%2 == 1 {
								return "", errors.New("down")
							}
							return "", nil
						}); err != nil {
							return 0, err
						}
						if _, err := workflow.Do(ctx, id+"-do", teller{given}, id+"-do"); err != nil {
							return 0, err
						}
					}
					return 0, nil
				}))
			}
			var errs []error
			for _, f := range fs {
				_, err := f.Get(ctx)
				errs = append(errs, err)
			}
			return 0, errors.Join(errs...)
		})
		st := journal.NewMemoryJournal()
		if _, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r")); err == nil {
			t.Fatal("two branches failed and the run did not")
		}
		v, err := st.View(bg, "r")
		if err != nil {
			t.Fatal(err)
		}
		var keys []string
		given.Range(func(id, key any) bool {
			k, ok := strings.CutPrefix(key.(string), string(v.Instance)+"/")
			if !ok {
				t.Fatalf("%s has the key %s", id, key)
			}
			keys = append(keys, id.(string)+" "+k)
			return true
		})
		if len(keys) != 22 { // 12 Runs, and a Do after each that did not fail
			t.Fatalf("%d calls told a key: %q", len(keys), keys)
		}
		slices.Sort(keys)
		seen[strings.Join(keys, " ")] = true
		order := ""
		for len(finished) > 0 {
			order += <-finished + " "
		}
		orders[order] = true
		down = false
		if _, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom(v.Anchor)); err != nil {
			t.Fatalf("a reset from %s leaves a failed call: %v", v.Anchor, err)
		}
	}
	if len(orders) < 2 {
		t.Fatal("every run finished in one order: the test shows nothing")
	}
	if len(seen) != 1 {
		t.Fatalf("%d runs in %d finish orders gave %d sets of keys", runs, len(orders), len(seen))
	}
}
