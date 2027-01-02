package enginetest_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAFreePlaceOfTwoIsOfferedAtOnce: runs wait for a key with two places. The write that frees a
// place makes the next waiter due, also while a waiter before it has an offer that no worker took,
// or was taken and not let in yet. The clock stands still from the first end on, so a waiter that
// were due later, or only after another write, would be missing.
func TestAFreePlaceOfTwoIsOfferedAtOnce(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		clk := clock.NewFake(time.Date(2027, 1, 2, 9, 0, 0, 0, time.UTC))
		r := newRig(t, limited(t, time.Minute), e, clk)
		names, ids := map[workflow.RunID]string{}, map[string]workflow.RunID{}
		for _, name := range strings.Fields("a b c d e f g h") {
			id := r.create("plan")
			names[id], ids[name] = name, id
			clk.Advance(time.Millisecond) // due in this order
		}
		has := map[string]backend.Claimed{}
		claim := func(want string) {
			t.Helper()
			var got []string
			for _, c := range r.claim(10, "plan") {
				name := names[c.Row.ID]
				has[name] = c
				got = append(got, name)
			}
			if slices.Sort(got); strings.Join(got, " ") != want {
				t.Fatalf("a claim took %q, want %q", got, want)
			}
		}
		letIn := func(name string, want bool) {
			t.Helper()
			ok, _, err := r.be.Admit(r.ctx, backend.Admission{Run: ids[name], Lease: has[name].Lease,
				Keys: []journal.LimitKey{{Key: "printer", Max: 2, ReleaseWhileWaiting: true}}})
			if err != nil || ok != want {
				t.Fatalf("admission of %s: %v, %v, want %v", name, ok, err, want)
			}
		}
		// offered is which waiters a claim would take now.
		offered := func(after, want string) {
			t.Helper()
			q := "SELECT id FROM " + e.Table(r.loc, "runs") + " WHERE blocked IS NOT NULL AND claim_at <= " + ph(e, 1) + " ORDER BY claim_at"
			rows, err := r.s.DB().QueryContext(r.ctx, q, clk.Now().UnixNano())
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var got []string
			for rows.Next() {
				var id workflow.RunID
				if err := rows.Scan(&id); err != nil {
					t.Fatal(err)
				}
				got = append(got, names[id])
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if strings.Join(got, " ") != want {
				t.Fatalf("after %s the waiters %q are due, want %q", after, got, want)
			}
		}

		claim("a b c d e f g h")
		for _, name := range strings.Fields("a b c d e f g h") {
			letIn(name, name < "c")
		}
		offered("the start", "")

		r.finish(has["a"])
		offered("the end of a", "c")
		r.finish(has["b"]) // nobody took the offer of c yet
		offered("the end of b", "c d")
		claim("c d")
		letIn("c", true)
		r.finish(has["c"]) // d is with a worker, and not let in yet
		offered("the end of c", "e")
		letIn("d", true)
		offered("the admission of d", "e")
		claim("e")
		letIn("e", true)

		r.settle(has["d"], journal.Settlement{Status: journal.RunWaiting})
		offered("d began to wait for a signal", "f")
		claim("f")
		letIn("f", true)
		if _, err := r.be.Deliver(r.ctx, ids["d"], journal.Record{ID: "go", DeliveryID: "1", Output: []byte(`1`), Codec: "json"}); err != nil {
			t.Fatal(err)
		}
		claim("d") // it has no place any more, and asks for one
		letIn("d", false)
		offered("d was refused", "")
		r.finish(has["e"])
		r.finish(has["f"])
		offered("the ends of e and f", "g h")
	})
}

// TestTwoPlacesAreBothUsed: each run prints only when another one prints beside it, under a limit
// of two. Each waits for a signal then, which frees its place, and prints once more. The engine's
// clock stands still, so no poll comes: a place that stayed free while runs wait would leave the
// other run alone for ever.
func TestTwoPlacesAreBothUsed(t *testing.T) {
	const runs = 12 // an even number: the last one has a partner too
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for _, slots := range []int{2, 10} {
			t.Run(fmt.Sprintf("%d slots", slots), func(t *testing.T) {
				ctx := limited(t, 2*time.Minute)
				clk := clock.NewFake(time.Date(2027, 1, 2, 9, 0, 0, 0, time.UTC))
				eng := engine.New(e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend(), engine.Clock(clk))
				partner := make(chan struct{})
				meet := func(ctx context.Context) (int, error) {
					select {
					case partner <- struct{}{}:
					case <-partner:
					case <-ctx.Done():
						return 0, ctx.Err()
					}
					return 1, nil
				}
				printed := make(chan struct{}, runs)
				more := workflow.NewSignal[int]("more")
				fl := workflow.Define("print", func(ctx workflow.Ctx, i int) (int, error) {
					if _, err := workflow.Run(ctx, "label", meet); err != nil {
						return 0, err
					}
					if _, err := workflow.Run(ctx, "tell", func(context.Context) (int, error) { printed <- struct{}{}; return 1, nil }); err != nil {
						return 0, err
					}
					if _, err := workflow.Wait(ctx, "more", more); err != nil {
						return 0, err
					}
					return workflow.Run(ctx, "copy", meet)
				}, workflow.Accepts(more)).LimitBy(2, func(int) string { return "printer" }, workflow.ReleaseWhileWaiting())
				var hs []workflow.Handle[int]
				for i := range runs {
					h, err := fl.Start(ctx, eng, i, workflow.Key(strconv.Itoa(i)))
					if err != nil {
						t.Fatal(err)
					}
					hs = append(hs, h)
				}
				w := eng.Worker(engine.Slots(slots))
				if err := w.Register(fl); err != nil {
					t.Fatal(err)
				}
				runWorker(t, ctx, w)
				for range runs {
					arrives(t, ctx, printed, "every run to print its label beside another")
				}
				for _, h := range hs {
					if err := workflow.Send(ctx, eng, h.Ref(), more, 1); err != nil {
						t.Fatal(err)
					}
				}
				for _, h := range hs {
					if _, err := h.Result(ctx); err != nil {
						t.Fatalf("a run did not print its copy beside another: %v", err)
					}
				}
			})
		}
	})
}
