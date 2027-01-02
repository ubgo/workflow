package contracttest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// What a run that a parcel starts comes to.
const (
	itemDone      = "pays and ends done"
	itemFails     = "pays and fails"
	itemUnheard   = "pays and gets no answer"
	itemLate      = "pays when it is told that it may"
	itemSpawns    = "pays with two runs of its own, and the second fails after it"
	itemCalls     = "calls a run that pays and fails, and then pays itself"
	itemGoesOn    = "pays, goes on as a new generation and ends done"
	itemStops     = "pays, goes on as a new generation and fails"
	itemGoesBlind = "pays, gets no answer, goes on as a new generation and ends done"
	itemAgain     = "pays and fails, and started again alone it pays with another card"
)

// boxTime is how long a parcel waits that does not wait for ever.
const boxTime = time.Hour

var (
	maySupply = workflow.NewSignal[string]("may-supply")
	mayRefund = workflow.NewSignal[string]("may-refund")
	isStopped = workflow.NewSignal[string]("is-stopped")
)

// supply is the input of an item.
type supply struct {
	Who  string
	Paid []string `json:",omitempty"` // what its generation before paid
}

// box is the input of a parcel.
type box struct {
	Told []string `json:",omitempty"` // what its generation before heard of
	Gen  int
}

type supplied = workflow.Group[[]string]

// spawnShape is one way in which a parcel starts runs that pay, and ends done.
type spawnShape struct {
	comes  map[string]string // by item
	parcel func(ctx workflow.Ctx, p *spawnLife, in box) ([]string, error)
	steps  []func(*spawnLife) // what happens each time that the order waits
	after  func(*spawnLife)   // what happens after it ended
	counts bool               // the ends say how each item ended and not what it paid
	desk   bool               // all items pay at one desk with one key
	paid   int                // how many payments the setting makes before undo is asked
	resets bool               // the order fails first, and an operator starts it again from the parcel
	fails  bool               // the order goes on over a parcel that did not end done
}

// spawnPaid is a payment that the bank knows.
type spawnPaid struct {
	id, who, key string
	run          workflow.RunID
	back         int
	named        bool // undo told a person of it
}

// spawnLife is one order with a parcel of that shape.
type spawnLife struct {
	*testing.T
	spawnShape
	db       *memory.Backend
	st       journal.InlineStore
	clk      *lives.Clock
	supplier workflow.Flow[supply, []string]
	paids    []*spawnPaid
	runs     map[workflow.RunID]supply // the input of each item
	waiting  []workflow.RunID
	parcels  workflow.RunID
	log      []string
}

// spawn starts an item for each name.
func (p *spawnLife) spawn(ctx workflow.Ctx, id string, who []string, opts ...workflow.SpawnOption) (supplied, error) {
	var in []supply
	for _, w := range who {
		in = append(in, supply{Who: w})
	}
	return workflow.Spawn(ctx, id, p.supplier, in, opts...)
}

// waitAll is a parcel that hears how each of them ended, and goes on over those that failed.
func (p *spawnLife) waitAll(ctx workflow.Ctx, id string, who []string, opts ...workflow.SpawnOption) ([]string, error) {
	g, err := p.spawn(ctx, id, who, opts...)
	if err != nil {
		return nil, err
	}
	res, err := workflow.Wait(ctx, id+"-all", g.Done())
	return p.heardOf(res.Children...), err
}

// heardOf are the payments that the ends tell of. With CountsOnly the end of all says which item is
// done and not what it paid, so the parcel tells of the item.
func (p *spawnLife) heardOf(children ...workflow.ChildResult[[]string]) (told []string) {
	for _, c := range children {
		if told = append(told, c.Out...); p.counts && c.Out == nil && c.Status == workflow.StatusDone {
			told = append(told, bothItems[c.Index])
		}
	}
	return told
}

// pay is the action of an item. The bank gives one payment for each key.
func (p *spawnLife) pay(run workflow.RunID, who string, unheard bool) spawnPay {
	return spawnPay{p, func(ctx context.Context) (string, error) {
		key := callKey(ctx)
		if p.desk {
			key = "the desk"
		}
		i := slices.IndexFunc(p.paids, func(x *spawnPaid) bool { return x.key == key })
		if i < 0 {
			i = len(p.paids)
			p.paids = append(p.paids, &spawnPaid{id: fmt.Sprintf("payment-%d", i), who: who, key: key, run: run})
			p.say("%s pays: payment-%d", who, i)
		}
		if unheard {
			return "", errLost
		}
		return p.paids[i].id, nil
	}}
}

type spawnPay struct {
	p  *spawnLife
	do func(context.Context) (string, error)
}

func (spawnPay) Name() string                                        { return "pay" }
func (spawnPay) Keyed() bool                                         { return true }
func (spawnPay) CanUndo() bool                                       { return true }
func (a spawnPay) Run(ctx context.Context, _ string) (string, error) { return a.do(ctx) }

func (a spawnPay) Undo(_ context.Context, _, id string) error {
	a.p.say("undo gives %s back", id)
	a.p.giveBack(id)
	return nil
}

// giveBack gives back a payment, or what an item paid.
func (p *spawnLife) giveBack(id string) {
	for _, x := range p.paids {
		if x.id == id || x.who == id {
			x.back++
		}
	}
}

func (p *spawnLife) allPaid() (ids []string) {
	for _, x := range p.paids {
		ids = append(ids, x.id)
	}
	return ids
}

func (p *spawnLife) say(format string, a ...any) { p.log = append(p.log, fmt.Sprintf(format, a...)) }

// item is the body of a run that pays.
func (p *spawnLife) item(ctx workflow.Ctx, in supply) ([]string, error) {
	info := workflow.Info(ctx)
	run, comes := info.Ref.ID, p.comes[in.Who]
	p.runs[run] = in
	pays := func(id string, unheard bool) ([]string, error) {
		paid, err := workflow.Do(ctx, id, p.pay(run, in.Who, unheard), in.Who)
		if err != nil {
			return nil, err
		}
		return []string{paid}, nil
	}
	switch comes {
	case itemLate:
		p.waiting = append(p.waiting, run)
		if _, err := workflow.Wait(ctx, "may-supply", maySupply); err != nil {
			return nil, err
		}
		return pays("pay", false)
	case itemSpawns:
		return p.waitAll(ctx, "own", []string{in.Who + "-1", in.Who + "-2"})
	case itemCalls:
		if _, err := workflow.Call(ctx, "own", p.supplier, supply{Who: in.Who + "-2"}); errors.Is(err, workflow.ErrWaiting) {
			return nil, err
		}
		return pays("pay", false)
	case itemGoesOn, itemStops, itemGoesBlind:
		if info.Generation > 1 {
			if comes == itemStops {
				return nil, errors.New("no courier")
			}
			return in.Paid, nil
		}
		paid, err := pays("pay", comes == itemGoesBlind)
		if errors.Is(err, workflow.ErrWaiting) {
			return nil, err
		}
		return nil, p.supplier.ContinueAsNew(ctx, supply{in.Who, paid})
	case itemAgain:
		if p.attemptOf(ctx) > 1 {
			return pays("pay-by-another-card", false)
		}
	}
	paid, err := pays("pay", comes == itemUnheard)
	if err == nil && comes != itemDone && comes != "" {
		return nil, errors.New("no courier")
	}
	return paid, err
}

// attemptOf is the attempt that the run of the body is in.
func (p *spawnLife) attemptOf(ctx workflow.Ctx) int {
	v, err := p.st.View(bg, workflow.Info(ctx).Ref.ID)
	if err != nil {
		p.Fatal(err)
	}
	return v.Attempt
}

// supplyNow lets the items go on that wait, which pay then.
func supplyNow(p *spawnLife) {
	for _, run := range slices.Compact(slices.Sorted(slices.Values(p.waiting))) {
		_, err := p.st.Deliver(bg, run, journal.Record{ID: maySupply.Name(), Output: []byte(`"now"`), DeliveryID: "now", At: p.clk.Now()})
		if err != nil {
			p.say("item %s is not told: %v", p.runs[run].Who, err)
			continue
		}
		_, err = workflow.RunInline(bg, p.supplier, p.runs[run], workflow.Store(p.st), workflow.Clock(p.clk), workflow.RunIDOf(run))
		p.say("item %s goes on: %v", p.runs[run].Who, err)
	}
	p.waiting = nil
}

// passBoxTime lets the time of the parcel's wait go by.
func passBoxTime(p *spawnLife) { p.clk.Pass(2 * boxTime) }

// startAgainAlone is an operator who starts the items again that failed.
func startAgainAlone(p *spawnLife) {
	for _, run := range slices.Sorted(maps.Keys(p.runs)) {
		if in := p.runs[run]; p.comes[in.Who] == itemAgain {
			_, err := workflow.RunInline(bg, p.supplier, in, workflow.Store(p.st), workflow.Clock(p.clk), workflow.RunIDOf(run), workflow.ResetFrom("pay#0"))
			p.say("item %s is started again alone: %v", in.Who, err)
		}
	}
}

// cancelParcel is an operator who cancels the parcel.
func cancelParcel(p *spawnLife) {
	begun, err := p.st.Begin(bg, journal.BeginRequest{Run: p.parcels, Operator: true, Now: p.clk.Now()})
	if err != nil {
		p.Fatal(err)
	}
	if _, err := p.st.Settle(bg, begun.Lease, journal.Settlement{Run: p.parcels, Status: journal.RunCancelled, Now: p.clk.Now()}); err != nil {
		p.Fatal(err)
	}
}

// pruneAll deletes all that may be deleted.
func pruneAll(p *spawnLife) {
	n, err := p.db.Prune(bg, backend.PruneRequest{Before: p.clk.Now().Add(time.Hour), N: 1000})
	if err != nil {
		p.Fatal(err)
	}
	p.say("%d runs are pruned", n)
}

func happens(all ...func(*spawnLife)) []func(*spawnLife) { return all }

// twoItems come to what is said of the second. The first pays and ends done.
func twoItems(second string) map[string]string { return map[string]string{"a": itemDone, "b": second} }

var bothItems = []string{"a", "b"}

// spawnShapes are the ways of a parcel to start runs that pay, to hear of them or not, and to end
// done all the same.
func spawnShapes() map[string]spawnShape {
	all := func(opts ...workflow.SpawnOption) func(workflow.Ctx, *spawnLife, box) ([]string, error) {
		return func(ctx workflow.Ctx, p *spawnLife, _ box) ([]string, error) {
			return p.waitAll(ctx, "suppliers", bothItems, opts...)
		}
	}
	ended := func(n int, opts ...workflow.SpawnOption) func(workflow.Ctx, *spawnLife, box) ([]string, error) {
		return func(ctx workflow.Ctx, p *spawnLife, _ box) ([]string, error) {
			g, err := p.spawn(ctx, "suppliers", bothItems, append(opts, workflow.ReportEach())...)
			var told []string
			for range n {
				if err != nil {
					break
				}
				var c workflow.ChildResult[[]string]
				c, err = workflow.Wait(ctx, "one", g.Ended())
				if err == nil {
					told = append(told, p.heardOf(c)...)
				}
			}
			return told, err
		}
	}
	boxed := func(opts ...workflow.SpawnOption) func(workflow.Ctx, *spawnLife, box) ([]string, error) {
		return func(ctx workflow.Ctx, p *spawnLife, _ box) ([]string, error) {
			g, err := p.spawn(ctx, "suppliers", bothItems, opts...)
			if err != nil {
				return nil, err
			}
			res, err := workflow.Wait(ctx, "suppliers-all", g.Done(), workflow.Timeout(boxTime))
			if errors.Is(err, workflow.ErrWaiting) {
				return nil, err
			}
			return p.heardOf(res.Children...), nil
		}
	}
	onwards := func(ctx workflow.Ctx, p *spawnLife, in box) ([]string, error) {
		if in.Gen > 0 {
			return in.Told, nil
		}
		told, err := p.waitAll(ctx, "suppliers", bothItems)
		if err != nil {
			return nil, err
		}
		return nil, workflow.Ref[box, []string]("parcel").ContinueAsNew(ctx, box{told, 1})
	}
	twice := func(second string, waits int) func(workflow.Ctx, *spawnLife, box) ([]string, error) {
		return func(ctx workflow.Ctx, p *spawnLife, _ box) (told []string, err error) {
			for i, who := range []string{"a", second} {
				g, err := p.spawn(ctx, "suppliers", []string{who})
				if err != nil {
					return nil, err
				}
				if i >= waits {
					continue
				}
				res, err := workflow.Wait(ctx, "all", g.Done())
				if err != nil {
					return nil, err
				}
				told = append(told, p.heardOf(res.Children...)...)
			}
			return told, nil
		}
	}
	shapes := map[string]spawnShape{
		"1 one end of two is taken":                               {comes: twoItems(itemDone), parcel: ended(1), paid: 2},
		"1 one end of two is taken, and the other failed":         {comes: twoItems(itemFails), parcel: ended(1), paid: 2},
		"1 both ends are taken, and one failed":                   {comes: twoItems(itemFails), parcel: ended(2), paid: 2},
		"1 one end is taken, and the other pays after the refund": {comes: twoItems(itemLate), parcel: ended(1, workflow.Detach()), after: supplyNow, paid: 2},
		"1 one end is taken, and the other pays before the refund": {comes: twoItems(itemLate), parcel: ended(1, workflow.Detach()),
			steps: happens(supplyNow), paid: 2},
		"2 no end is taken":                 {comes: twoItems(itemDone), parcel: ended(0), paid: 2},
		"2 no end is taken, and one failed": {comes: twoItems(itemFails), parcel: ended(0, workflow.Detach()), paid: 2},
		"2 the end of all is there, and the flow waited for something else": {comes: twoItems(itemFails), steps: happens(passBoxTime), paid: 2,
			parcel: func(ctx workflow.Ctx, p *spawnLife, _ box) ([]string, error) {
				if _, err := p.spawn(ctx, "suppliers", bothItems); err != nil {
					return nil, err
				}
				if _, err := workflow.Wait(ctx, "is-stopped", isStopped, workflow.Timeout(boxTime)); errors.Is(err, workflow.ErrWaiting) {
					return nil, err
				}
				return nil, nil
			}},
		"3 counts only, both are done":       {comes: twoItems(itemDone), parcel: all(workflow.CountsOnly()), paid: 2, counts: true},
		"3 counts only, one failed":          {comes: twoItems(itemFails), parcel: all(workflow.CountsOnly()), paid: 2, counts: true},
		"3 counts only, one end is taken":    {comes: twoItems(itemFails), parcel: ended(1, workflow.CountsOnly()), paid: 2, counts: true},
		"3 counts only, both ends are taken": {comes: twoItems(itemFails), parcel: ended(2, workflow.CountsOnly()), paid: 2, counts: true},
		"4 the time of the wait is over, and one pays before the refund": {comes: twoItems(itemLate), parcel: boxed(workflow.Detach()),
			steps: happens(passBoxTime, supplyNow), paid: 2},
		"4 the time of the wait is over, and one pays after the refund": {comes: twoItems(itemLate), parcel: boxed(workflow.Detach()),
			steps: happens(passBoxTime), after: supplyNow, paid: 2},
		"4 the time of the wait is over, and the one that waits is cancelled": {comes: twoItems(itemLate), parcel: boxed(),
			steps: happens(passBoxTime), after: supplyNow, paid: 1},
		"4 a Select goes another way": {comes: twoItems(itemLate), steps: happens(passBoxTime, supplyNow), paid: 2,
			parcel: func(ctx workflow.Ctx, p *spawnLife, _ box) ([]string, error) {
				g, err := p.spawn(ctx, "suppliers", bothItems, workflow.Detach())
				if err != nil {
					return nil, err
				}
				return workflow.Select(ctx, "which",
					workflow.On(g.Done(), func(_ workflow.Ctx, r workflow.GroupResult[[]string]) ([]string, error) {
						return p.heardOf(r.Children...), nil
					}),
					workflow.OnTimeout(boxTime, func(workflow.Ctx) ([]string, error) { return nil, nil }))
			}},
		"5 an item that spawns": {paid: 3, parcel: all(),
			comes: map[string]string{"a": itemDone, "b": itemSpawns, "b-1": itemDone, "b-2": itemFails}},
		"5 an item that spawns, and of which nobody takes the end": {paid: 3, parcel: ended(1),
			comes: map[string]string{"a": itemDone, "b": itemSpawns, "b-1": itemDone, "b-2": itemDone}},
		"5 an item that calls": {paid: 3, parcel: all(), comes: map[string]string{"a": itemDone, "b": itemCalls, "b-2": itemFails}},
		"5 an item that calls, and the call gets no answer": {paid: 3, parcel: all(),
			comes: map[string]string{"a": itemDone, "b": itemCalls, "b-2": itemUnheard}},
		"6 an item goes on as a new generation":                    {comes: twoItems(itemGoesOn), parcel: all(), paid: 2},
		"6 an item goes on as a new generation, and fails":         {comes: twoItems(itemStops), parcel: all(), paid: 2},
		"6 an item goes on as a new generation, without an answer": {comes: twoItems(itemGoesBlind), parcel: all(), paid: 2},
		"6 an item is started again alone while the parcel waits": {comes: map[string]string{"a": itemLate, "b": itemAgain}, parcel: all(),
			steps: happens(startAgainAlone, supplyNow), paid: 3},
		"6 an item is started again alone, and its second end is taken too": {comes: map[string]string{"a": itemLate, "b": itemAgain},
			parcel: ended(1, workflow.Detach()), steps: happens(startAgainAlone, supplyNow), paid: 2},
		"7 the same Spawn twice, the second fails":            {comes: twoItems(itemFails), parcel: twice("b", 2), paid: 2},
		"7 the same Spawn twice, nobody waits for the second": {comes: twoItems(itemDone), parcel: twice("b", 1), paid: 2},
		"7 the same Spawn twice of the same item":             {comes: twoItems(itemDone), parcel: twice("a", 1), paid: 2},
		"7 another list after a reset": {comes: twoItems(itemFails), resets: true, paid: 2,
			parcel: func(ctx workflow.Ctx, p *spawnLife, _ box) ([]string, error) {
				if p.attemptOf(ctx) > 1 {
					return p.waitAll(ctx, "suppliers", []string{"a"})
				}
				if _, err := p.waitAll(ctx, "suppliers", bothItems); err != nil {
					return nil, err
				}
				return nil, errors.New("one failed")
			}},
		"7 no list after a reset": {comes: twoItems(itemFails), resets: true, paid: 2,
			parcel: func(ctx workflow.Ctx, p *spawnLife, _ box) ([]string, error) {
				if p.attemptOf(ctx) > 1 {
					return nil, nil
				}
				if _, err := p.waitAll(ctx, "suppliers", bothItems); err != nil {
					return nil, err
				}
				return nil, errors.New("one failed")
			}},
		"8 two items pay at one desk, and one fails": {comes: twoItems(itemFails), parcel: all(), desk: true, paid: 1},
		"8 two items pay at one desk, and the one that is heard of fails": {comes: map[string]string{"a": itemFails, "b": itemDone}, parcel: ended(1),
			desk: true, paid: 1},
		"10 the generation with the items is pruned": {comes: twoItems(itemFails), parcel: onwards, after: pruneAll, paid: 2},
		"10 the generation with the items is pruned before the refund": {comes: twoItems(itemFails), parcel: onwards,
			steps: happens(pruneAll), paid: 2},
		"10 the generation with the items stays":               {comes: twoItems(itemFails), parcel: onwards, paid: 2},
		"10 a generation is pruned whose items all ended done": {comes: twoItems(itemDone), parcel: onwards, after: pruneAll, paid: 2},
		"10 items that ended are pruned if they may be":        {comes: twoItems(itemFails), parcel: ended(0, workflow.Detach()), steps: happens(pruneAll), paid: 2},
		"11 the parcel is cancelled, and its item pays after the refund": {comes: twoItems(itemLate), parcel: all(workflow.Detach()),
			steps: happens(cancelParcel), after: supplyNow, paid: 2, fails: true},
		"11 the parcel is cancelled, and its item pays before the refund": {comes: twoItems(itemLate), parcel: all(workflow.Detach()),
			steps: happens(cancelParcel, supplyNow), paid: 2, fails: true},
	}
	many := spawnShape{comes: map[string]string{}, paid: 300}
	var names []string
	for i := range many.paid {
		names = append(names, fmt.Sprintf("m%d", i))
		if many.comes[names[i]] = itemDone; i%3 == 0 {
			many.comes[names[i]] = itemFails
		}
	}
	many.parcel = func(ctx workflow.Ctx, p *spawnLife, _ box) ([]string, error) {
		return p.waitAll(ctx, "suppliers", names)
	}
	shapes["9 many items, and each third fails"] = many
	return shapes
}

// An order calls a parcel whose runs pay, gives back what the parcel told of, and fails. Whatever
// the parcel heard of its runs, each payment is given back, or somebody hears of it, and no payment
// is given back twice.
func TestAParcelTellsOfEachPaymentOfItsRuns(t *testing.T) {
	t.Parallel()
	for name, shape := range spawnShapes() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			clk := &lives.Clock{}
			db := memory.New(memory.WithClock(clk))
			p := &spawnLife{T: t, spawnShape: shape, db: db, st: db.Inline(), clk: clk, runs: map[workflow.RunID]supply{}}
			p.supplier = workflow.Define("supplier", p.item, workflow.Accepts(maySupply))
			p.play()
		})
	}
}

// play is the order, what happens beside it, and undo.
func (p *spawnLife) play() {
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in box) ([]string, error) {
		p.parcels = workflow.Info(ctx).Ref.ID
		return p.parcel(ctx, p, in)
	}, workflow.Accepts(isStopped))
	order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		told, err := workflow.Call(ctx, "parcel", parcel, box{})
		if errors.Is(err, workflow.ErrWaiting) || err != nil && !p.fails {
			return "", err
		}
		sent, _ := workflow.LastCall(ctx)
		if _, err := workflow.Wait(ctx, "may-refund", mayRefund); err != nil {
			return "", err
		}
		refund := keyedAct("refund", func(_ context.Context, ids []string) (string, error) {
			if err != nil { // the parcel has no result, so the order asks the bank for all that is of it
				ids = p.allPaid()
			}
			for _, id := range ids {
				p.giveBack(id)
			}
			p.say("the order gives back %v", ids)
			return "refunded", nil
		})
		if _, err := workflow.Do(workflow.Compensating(ctx, sent), "refund", refund, told); err != nil {
			return "", err
		}
		return "", workflow.Permanent(errors.New("no courier"))
	}, workflow.Accepts(mayRefund))
	steps := p.steps
	run := func(more ...workflow.InlineOption) error {
		for {
			_, err := workflow.RunInline(bg, order, "o1", append(more, workflow.Store(p.st), workflow.Clock(p.clk), workflow.RunIDOf("o"),
				workflow.Answers(func(_ context.Context, w workflow.Waiting) ([]byte, error) {
					if len(steps) > 0 || w.Signal != mayRefund.Name() {
						return nil, workflow.ErrWaiting
					}
					return []byte(`"yes"`), nil
				}))...)
			if !errors.Is(err, workflow.ErrWaiting) || len(steps) == 0 {
				return err
			}
			more = nil
			steps[0](p)
			steps = steps[1:]
		}
	}
	failed := run()
	if p.resets {
		failed = run(workflow.ResetFrom("parcel#0"))
	}
	p.say("the order ends: %v", failed)
	if failed == nil || !strings.HasPrefix(failed.Error(), "no courier") {
		p.Fatalf("setting: the order ended with %v\n%s", failed, strings.Join(p.log, "\n"))
	}
	p.hearError(failed)
	if p.after != nil {
		p.after(p)
	}
	if len(p.paids) != p.paid {
		p.Fatalf("setting: %d payments, want %d\n%s", len(p.paids), p.paid, strings.Join(p.log, "\n"))
	}
	p.hearStandings()
	p.hearReaders()
	p.hearUndo()
	if p.Failed() {
		p.Logf("what happened:\n  %s", strings.Join(p.log, "\n  "))
	}
}

// hearError is whoever ran the order: when a payment stands, its error is no last word.
func (p *spawnLife) hearError(failed error) {
	for _, x := range p.paids {
		if x.back == 0 && (workflow.IsPermanent(failed) || !strings.Contains(failed.Error(), "may still stand")) {
			p.Errorf("whoever ran the order hears that nothing is left, and %s by %s stands: %v", x.id, x.who, failed)
		}
	}
}

func (p *spawnLife) hearStandings() {
	err := journal.Standings(func(id journal.RunID) (journal.View, error) { return p.st.View(bg, id) }, "o", func(s journal.Standing) error {
		for _, x := range p.paids {
			isOf := x.run == s.Run && s.Record.Kind == journal.KindDo && !s.Live && !s.Gone
			if !isOf || s.Record.Status == journal.StatusDone && string(s.Record.Output) != `"`+x.id+`"` {
				continue
			}
			p.say("Standings says %q of %s %s of %s", s.Word, s.Path, s.Record.Key, x.id)
			if s.Word == journal.UndoneDone && x.back == 0 {
				p.Errorf("Standings says that %s by %s was given back, and it stands", x.id, x.who)
			}
			if s.Word == "" && x.back > 0 {
				p.Errorf("Standings says that %s by %s stands, and it was given back", x.id, x.who)
			}
		}
		return nil
	})
	if err != nil {
		p.Error(err)
	}
}

func (p *spawnLife) actions() []undo.Action {
	a, ok := undo.Undoable[string, string](spawnPay{p: p})
	if !ok {
		p.Fatal("setting: the payment has no undo")
	}
	return []undo.Action{a}
}

// hearReaders holds all who read the history against one another.
func (p *spawnLife) hearReaders() {
	report, err := agree.Readers{Store: p.st, Run: "o", Actions: p.actions()}.Contradict(bg)
	if err != nil {
		p.Error(err)
	}
	for _, c := range report.Found {
		p.Errorf("%s: %s", c.Kind, c.How)
	}
}

// hearUndo is a person who runs undo, and looks at the bank for each name that it asks about.
func (p *spawnLife) hearUndo() {
	var skip []string
	for range 5 {
		_, err := undo.Run(bg, p.st, "o", p.actions(), undo.Skip(skip...))
		p.say("undo: %v", err)
		var left *undo.NotCoveredError
		if !errors.As(err, &left) {
			if err != nil {
				p.Errorf("undo: %v", err)
			}
			break
		}
		for _, name := range left.Keys {
			p.look(name)
		}
		skip = append(skip, left.Keys...)
	}
	for _, x := range p.paids {
		if x.back > 1 {
			p.Errorf("%s by %s was given back %d times", x.id, x.who, x.back)
		}
		if x.back == 0 && !x.named {
			p.Errorf("%s by %s stands, and nobody names it", x.id, x.who)
		}
	}
}

// look marks the payments that the name speaks of. That of a deleted generation speaks of all that
// its runs did.
func (p *spawnLife) look(name string) {
	tries, err := agree.Readers{Store: p.st, Run: "o", Actions: p.actions()}.TriesFrom(bg, name)
	if err != nil {
		p.Fatal(err)
	}
	for _, x := range p.paids {
		if len(tries) == 0 || slices.ContainsFunc(tries, func(at agree.TryID) bool { return at.Run == x.run }) {
			x.named = true
		}
	}
}
