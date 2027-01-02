package contracttest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/memory"
)

var mayGoOn = workflow.NewSignal[string]("may-go-on")

// toldLife is an order with a parcel that calls a supplier, and ends done without knowing all that the
// supplier did.
type toldLife struct {
	*testing.T
	db               *memory.Backend
	st               journal.InlineStore
	clk              *lives.Clock
	parcel, supplier workflow.RunID
	flow             workflow.Flow[string, string] // the supplier
	isAgain          bool                          // the supplier is started again alone
	paid, back       map[string]int                // by payment
}

func (l *toldLife) pay(ctx workflow.Ctx, id string) (workflow.CallRef, error) {
	_, err := workflow.Do(ctx, "pay-"+id, keyedAct("pay", func(ctx context.Context, _ string) (string, error) {
		callKey(ctx)
		l.paid[id] = 1
		return id, nil
	}), id)
	paid, _ := workflow.LastCall(ctx)
	return paid, err
}

// giveBack is a refund that works. Its answer may get lost.
func (l *toldLife) giveBack(ctx workflow.Ctx, paid workflow.CallRef, id string, isLost bool) error {
	_, err := workflow.Do(workflow.Compensating(ctx, paid), "refund-"+id, keyedAct("refund", func(ctx context.Context, _ string) (string, error) {
		callKey(ctx)
		l.back[id]++
		if isLost {
			return "", errLost
		}
		return id, nil
	}), id)
	return err
}

// startSupplierAgain is an operator who starts the supplier again alone.
func (l *toldLife) startSupplierAgain() {
	l.isAgain = true
	_, err := workflow.RunInline(bg, l.flow, "", workflow.Store(l.st), workflow.Clock(l.clk), workflow.RunIDOf(l.supplier), workflow.ResetFrom("deliver#0"))
	if err != nil || l.back["card"] != 1 {
		l.Fatalf("setting: the supplier started again ends with %v, and %d refunds", err, l.back["card"])
	}
}

func (l *toldLife) letParcelGoOn() {
	if _, err := l.st.Deliver(bg, l.parcel, journal.Record{ID: mayGoOn.Name(), Output: []byte(`"now"`), DeliveryID: "now", At: l.clk.Now()}); err != nil {
		l.Fatal("setting:", err)
	}
}

func (l *toldLife) prune() {
	if _, err := l.db.Prune(bg, backend.PruneRequest{Before: l.clk.Now().Add(time.Hour), N: 1000}); err != nil {
		l.Fatal("setting:", err)
	}
	if v, err := l.st.View(bg, l.parcel); err != nil || len(v.Past) != 1 || v.Past[0].Pruned == nil {
		l.Fatalf("setting: the generation with the call is not deleted: %+v, %v", v.Past, err)
	}
}

// paysAndFails is a supplier that fails after it paid. Started again alone it gives the payment back.
func (l *toldLife) paysAndFails(ctx workflow.Ctx) error {
	paid, err := l.pay(ctx, "card")
	if err != nil {
		return err
	}
	if l.isAgain {
		return l.giveBack(ctx, paid, "card", false)
	}
	_, err = workflow.Do(ctx, "deliver", keyedAct("deliver", func(ctx context.Context, _ string) (string, error) {
		callKey(ctx)
		return "", workflow.Permanent(errors.New("no courier"))
	}), "")
	return err
}

// goesOver lets a parcel go on when its call is over, whatever came of it.
func goesOver(err error) error {
	if errors.Is(err, workflow.ErrWaiting) {
		return err
	}
	return nil
}

// The supplier of a parcel gave its payment back, or may have, and nobody told the parcel. The parcel
// ends done and the order fails. The error of the order says that the parcel may still stand, and is not
// permanent: who read that nothing is left would never look.
func TestTheErrorSpeaksOfADoubtThatNobodyTold(t *testing.T) {
	again := func(l *toldLife) { l.startSupplierAgain(); l.letParcelGoOn() }
	againAndPrune := func(l *toldLife) { l.startSupplierAgain(); l.prune(); l.letParcelGoOn() }
	fails := func(ctx workflow.Ctx, l *toldLife, _ string) error { return l.paysAndFails(ctx) }
	waits := func(ctx workflow.Ctx) error {
		_, err := workflow.Wait(ctx, "may-go-on", mayGoOn)
		return err
	}
	type parcelBody = func(ctx workflow.Ctx, l *toldLife, gen int) error
	// The parcel starts the supplier in its first generation and waits in the second: an operator can start
	// the supplier again alone only when the parcel is past the call.
	inOlder := func(start func(ctx workflow.Ctx, l *toldLife) error) parcelBody {
		return func(ctx workflow.Ctx, l *toldLife, gen int) error {
			if gen > 1 {
				return waits(ctx)
			}
			if err := start(ctx, l); err != nil {
				return err
			}
			return workflow.Ref[string, string]("parcel").ContinueAsNew(ctx, "")
		}
	}
	calls := inOlder(func(ctx workflow.Ctx, l *toldLife) error { return l.callAndGoOn(ctx) })
	spawns := inOlder(func(ctx workflow.Ctx, l *toldLife) error { return l.spawnAndWait(ctx, "") })
	for name, c := range map[string]struct {
		supplier func(ctx workflow.Ctx, l *toldLife, in string) error
		parcel   func(ctx workflow.Ctx, l *toldLife, gen int) error
		beside   func(*toldLife) // what happens while the order waits
	}{
		"the time of the call passed, and the supplier had given it back": {
			supplier: func(ctx workflow.Ctx, l *toldLife, _ string) error {
				paid, err := l.pay(ctx, "card")
				if err != nil {
					return err
				}
				if err := l.giveBack(ctx, paid, "card", false); err != nil {
					return err
				}
				return waits(ctx)
			},
			parcel: func(ctx workflow.Ctx, l *toldLife, _ int) error {
				_, err := workflow.Call(ctx, "supplier", l.flow, "", workflow.Timeout(boxTime))
				return goesOver(err)
			},
			beside: func(l *toldLife) { l.clk.Pass(2 * boxTime) }},
		"a supplier was called in an older generation, and started again alone":  {beside: again, supplier: fails, parcel: calls},
		"a supplier was spawned in an older generation, and started again alone": {beside: again, supplier: fails, parcel: spawns},
		"the same with a call, and then the older generation was deleted":        {beside: againAndPrune, supplier: fails, parcel: calls},
		"the same with a Spawn, and then the older generation was deleted":       {beside: againAndPrune, supplier: fails, parcel: spawns},
		"three names of a doubt, and the fourth thing stands": {
			supplier: func(ctx workflow.Ctx, l *toldLife, in string) error {
				if in == "last" {
					return l.paysAndFails(ctx)
				}
				for _, id := range []string{"a", "b", "c"} {
					paid, err := l.pay(ctx, id)
					if err != nil {
						return err
					}
					if err := l.giveBack(ctx, paid, id, true); errors.Is(err, workflow.ErrWaiting) {
						return err
					}
				}
				return l.spawnAndWait(ctx, "last")
			},
			parcel: func(ctx workflow.Ctx, l *toldLife, _ int) error {
				if _, err := workflow.Call(ctx, "supplier", l.flow, ""); err != nil {
					return err
				}
				called, _ := workflow.LastCall(ctx)
				// The supplier told of nothing to give back.
				_, err := workflow.Do(workflow.Compensating(ctx, called), "refund", keyedAct("refund", func(ctx context.Context, in string) (string, error) {
					callKey(ctx)
					return in, nil
				}), "")
				return err
			}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			clk := &lives.Clock{}
			db := memory.New(memory.WithClock(clk))
			l := &toldLife{T: t, db: db, st: db.Inline(), clk: clk, paid: map[string]int{}, back: map[string]int{}}
			l.flow = workflow.Define("supplier", func(ctx workflow.Ctx, in string) (string, error) {
				l.supplier = workflow.Info(ctx).Ref.ID
				return "supplied", c.supplier(ctx, l, in)
			}, workflow.Accepts(mayGoOn))
			parcel := workflow.Define("parcel", func(ctx workflow.Ctx, _ string) (string, error) {
				info := workflow.Info(ctx)
				l.parcel = info.Ref.ID
				return "sent", c.parcel(ctx, l, info.Generation)
			}, workflow.Accepts(mayGoOn))
			order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
				if _, err := workflow.Call(ctx, "parcel", parcel, ""); err != nil {
					return "", err
				}
				return "", workflow.Permanent(errors.New("no courier goes there"))
			})
			run := func() error {
				_, err := workflow.RunInline(bg, order, "o1", workflow.Store(l.st), workflow.Clock(clk), workflow.RunIDOf("o"),
					workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return nil, workflow.ErrWaiting }))
				return err
			}
			failed := run()
			if c.beside != nil {
				if !errors.Is(failed, workflow.ErrWaiting) {
					t.Fatalf("setting: the order does not wait: %v", failed)
				}
				c.beside(l)
				failed = run()
			}
			said := fmt.Sprint(failed)
			_, left, isListed := strings.Cut(said, "; may still stand: ")
			if !strings.HasPrefix(said, "no courier goes there") || len(l.back) == 0 {
				t.Fatalf("setting: the order ends with %q; paid %v, given back %v", said, l.paid, l.back)
			}
			if !isListed || !strings.HasPrefix(left, "parcel#0") || workflow.IsPermanent(failed) {
				t.Errorf("paid %v and given back %v, and the error hides the parcel:\n%s", l.paid, l.back, said)
			}
			report, err := agree.Readers{Store: l.st, Run: "o"}.Contradict(bg)
			if err != nil {
				t.Fatal(err)
			}
			for _, x := range report.Found {
				t.Errorf("the readers: %s: %s", x.Kind, x.How)
			}
		})
	}
}

// callAndGoOn calls a detached supplier, and goes on when it failed.
func (l *toldLife) callAndGoOn(ctx workflow.Ctx) error {
	_, err := workflow.Call(ctx, "supplier", l.flow, "", workflow.Detach())
	return goesOver(err)
}

// spawnAndWait starts one detached supplier, and hears that it failed.
func (l *toldLife) spawnAndWait(ctx workflow.Ctx, in string) error {
	g, err := workflow.Spawn(ctx, "suppliers", l.flow, []string{in}, workflow.Detach())
	if err != nil {
		return err
	}
	_, err = workflow.Wait(ctx, "suppliers-all", g.Done())
	return err
}
