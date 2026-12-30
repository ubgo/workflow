package engine_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

// The cart changed, and below the payment of the old one a capture still waits
// for its signal. It has done nothing yet and will: the plan and the pages of the
// order and of its new payment name it, also when it is an item of a Spawn that
// the new list does not have.
func TestARunLeftGoingIsTold(t *testing.T) {
	for _, spawn := range []bool{false, true} {
		t.Run(fmt.Sprint("spawn ", spawn), func(t *testing.T) {
			r := newFakeRig(t)
			cart, fails, charges := "A", true, 0
			sig := workflow.NewSignal[in]("shipped")
			capture := workflow.Define("left-capture", func(ctx workflow.Ctx, v in) (out, error) {
				if _, err := workflow.Wait(ctx, "shipped", sig); err != nil {
					return out{}, err
				}
				return workflow.Do(ctx, "card", keyedFn{"card", func(context.Context, in) (out, error) { charges++; return out{}, nil }}, v)
			}, workflow.Accepts(sig))
			pay := workflow.Define("left-pay", func(ctx workflow.Ctx, v in) (out, error) {
				_, err := workflow.Spawn(ctx, "capture", capture, []in{v}, workflow.Detach())
				return out{}, err
			})
			order := workflow.Define("left-order", func(ctx workflow.Ctx, v in) (out, error) {
				id, err := workflow.Run(ctx, "cart", func(context.Context) (string, error) { return cart, nil }, workflow.ReadOnly())
				if err != nil {
					return out{}, err
				}
				if spawn {
					g, err := workflow.Spawn(ctx, "pay", pay, []in{{ID: id}})
					if err != nil {
						return out{}, err
					}
					if _, err := workflow.Wait(ctx, "paid", g.Done()); err != nil {
						return out{}, err
					}
				} else if _, err := workflow.Call(ctx, "pay", pay, in{ID: id}); err != nil {
					return out{}, err
				}
				return out{}, ro(ctx, "courier", func() error {
					if fails {
						return errC
					}
					return nil
				})
			})
			r.worker(r.eng, defs(capture, pay, order))
			h, err := order.Start(r.ctx, r.eng, in{ID: "o"})
			if err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)
			left := r.runsOf("left-capture")
			if len(left) != 1 || left[0].Status != journal.RunWaiting {
				t.Fatalf("the capture does not wait: %+v", left)
			}
			cart, fails = "B", false
			req := journal.ResetRequest{From: "cart#0"}
			plan, err := r.eng.PlanReset(r.ctx, h.Ref(), req)
			if err != nil {
				t.Fatal(err)
			}
			if err := r.eng.Reset(r.ctx, h.Ref(), req); err != nil {
				t.Fatal(err)
			}
			if _, err := h.Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			says := fmt.Sprintf("has not ended, and may still act (run %s)", left[0].ID)
			if notes := strings.Join(plan.Notes, "\n"); !strings.Contains(notes, says) {
				t.Errorf("the plan does not name the capture: %q", notes)
			}
			told := map[string]int{}
			for _, x := range append(r.runsOf("left-pay"), r.runsOf("left-order")...) {
				v, err := history.Read(r.ctx, r.eng.Backend(), workflow.RunRef{ID: x.ID})
				if err != nil {
					t.Fatal(err)
				}
				for _, e := range v.Page {
					told[v.Flow] += strings.Count(string(e.Output), says)
				}
			}
			want := 1
			if spawn { // an item's own page is about that item
				want = 0
			}
			if told["left-order"] != 1 || told["left-pay"] != want {
				t.Errorf("the pages name the capture %v", told)
			}
			if charges != 0 {
				t.Errorf("%d charges before a signal", charges)
			}
		})
	}
}
