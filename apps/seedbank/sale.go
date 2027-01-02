package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/update"
)

var (
	join    = workflow.NewSignal[Buyer]("join")
	paidUp  = workflow.NewSignal[Paid]("paid-up")
	leave   = workflow.NewSignal[update.Request[string]]("leave")
	weighed = workflow.NewSignal[Weight]("weighed")
)

// Sale is the sale of the shares of one harvest.
type Sale struct {
	Name   string `json:"name" workflow:"required"`
	Shares int    `json:"shares" workflow:"required"`
	Cents  int    `json:"cents" workflow:"required"` // the price of a share
}

// Buyer buys one share.
type Buyer struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Account string `json:"account" workflow:"required"`
}

// Weight is what the harvest weighed and what a kilo brought.
type Weight struct {
	Kilos        int `json:"kilos" workflow:"required"`
	CentsPerKilo int `json:"centsPerKilo" workflow:"required"`
}

// SaleResult is how a sale ended. ByHand are the buyers whose bank said no to us: a person
// settles those.
type SaleResult struct {
	State  string   `json:"state"` // "given back" or "shared out"
	Paid   int      `json:"paid"`
	ByHand []string `json:"byHand,omitempty"`
}

const (
	maxShares    = 200
	sellFor      = 10 * day
	correctFor   = 7 * day // how long a weight may be corrected
	leavePercent = 95
)

// A buyer's share is in one of these states.
const (
	sharePaying  = "paying"
	sharePaid    = "paid"
	shareRefused = "refused"
	shareLeft    = "left"
)

// share is what the flow knows of one buyer.
type share struct {
	Buyer
	state  string
	charge string
	group  workflow.Group[Paid]
	left   *workflow.Group[Paid] // the give-back after the buyer left
}

// selling is the body's own memory. Each pass builds it again from the saved calls.
type selling struct {
	a     *App
	s     Sale
	id    string
	order []*share // as they came
	by    map[string]*share
	out   SaleResult
}

func (a *App) runSale(ctx workflow.Ctx, s Sale) (SaleResult, error) {
	sl := &selling{a: a, s: s, id: string(workflow.Info(ctx).Ref.ID), by: map[string]*share{}}
	begin, err := a.now(ctx, "begin")
	if err != nil {
		return sl.out, err
	}
	if err := sl.sell(ctx, begin.Add(sellFor)); err != nil {
		return sl.out, err
	}
	enough := 2*sl.count(sharePaid) >= s.Shares
	if err := sl.settleLate(ctx); err != nil {
		return sl.out, err
	}
	sl.out.Paid = sl.count(sharePaid)
	if !enough {
		sl.out.State = "given back"
		err = sl.giveAllBack(ctx)
	} else {
		sl.out.State = "shared out"
		err = sl.shareOut(ctx)
	}
	return sl.out, err
}

func (sl *selling) count(state string) (n int) {
	for _, b := range sl.order {
		if b.state == state {
			n++
		}
	}
	return n
}

// sell takes buyers until the end. The end is a child that sleeps, so every Select waits for
// one and the same date, also in a pass after a reset.
func (sl *selling) sell(ctx workflow.Ctx, end time.Time) error {
	over, err := workflow.Spawn(ctx, "selling-ends", sl.a.alarm, []time.Time{end})
	if err != nil {
		return err
	}
	for closed := false; !closed; {
		closed, err = workflow.Select(ctx, "sell",
			workflow.On(join, func(ctx workflow.Ctx, b Buyer) (bool, error) { return false, sl.join(ctx, b) }),
			workflow.On(paidUp, func(_ workflow.Ctx, p Paid) (bool, error) { sl.settled(p); return false, nil }),
			workflow.On(leave, func(ctx workflow.Ctx, r update.Request[string]) (bool, error) { return false, sl.leave(ctx, r) }),
			workflow.On(over.Done(), func(workflow.Ctx, workflow.GroupResult[bool]) (bool, error) { return true, nil }))
		if err != nil {
			return err
		}
		if err := workflow.Progress(ctx, map[string]int{"buyers": len(sl.order), "paid": sl.count(sharePaid)}); err != nil {
			return err
		}
	}
	return nil
}

// join charges a buyer in a run of its own, so 200 of them pay side by side.
func (sl *selling) join(ctx workflow.Ctx, b Buyer) error {
	sh := sl.by[b.ID]
	switch {
	case sh == nil && len(sl.order) >= sl.s.Shares:
		return nil
	case sh == nil:
		sh = &share{}
		sl.by[b.ID] = sh
		sl.order = append(sl.order, sh)
	case sh.state != shareRefused: // it paid, pays or left; only a refused one may try again
		return nil
	}
	sh.Buyer, sh.state = b, sharePaying
	var err error
	sh.group, err = workflow.Spawn(ctx, "pay", sl.a.take, []Money{{Account: b.Account, Cents: sl.s.Cents, Group: sl.id, Party: b.ID,
		Tell: workflow.Info(ctx).Ref}})
	return err
}

func (sl *selling) settled(p Paid) {
	sh := sl.by[p.Party]
	if sh == nil || sh.state != sharePaying {
		return
	}
	sh.state, sh.charge = sharePaid, p.ID
	if p.Refused {
		sh.state = shareRefused
	}
}

// leave gives a buyer 95 percent back. The answer says whether the buyer is out.
func (sl *selling) leave(ctx workflow.Ctx, r update.Request[string]) error {
	sh := sl.by[r.Body]
	if sh != nil && sh.state == sharePaid {
		back, err := workflow.Spawn(ctx, "leave", sl.a.refund, []GiveBack{{Charge: sh.charge, Cents: sl.s.Cents * leavePercent / 100, Group: sl.id, Party: sh.ID}})
		if err != nil {
			return err
		}
		sh.state, sh.left = shareLeft, &back
	}
	_, err := update.Reply(ctx, r, func(context.Context, string) (bool, error) { return sh != nil && sh.state == shareLeft, nil })
	return err
}

// settleLate waits for the charges that were still under way when the selling ended, and for
// what goes back to those who left.
func (sl *selling) settleLate(ctx workflow.Ctx) error {
	for _, sh := range sl.order {
		if sh.state == sharePaying {
			all, err := workflow.Wait(ctx, "late", sh.group.Done())
			if err != nil {
				return err
			}
			if all.Succeeded == 0 {
				return errors.New("nobody knows whether a buyer paid")
			}
			sl.settled(all.Children[0].Out)
		}
		if sh.left != nil {
			all, err := workflow.Wait(ctx, "gave-back", sh.left.Done())
			if err := sl.byHand(all, err); err != nil {
				return err
			}
		}
	}
	return nil
}

// byHand notes the buyers whose bank said no, and fails the sale when a payment failed in
// another way: then an operator mends it from that place.
func (sl *selling) byHand(all workflow.GroupResult[Paid], err error) error {
	if err != nil {
		return err
	}
	for _, c := range all.Children {
		if c.Status == workflow.StatusDone && c.Out.Refused {
			sl.out.ByHand = append(sl.out.ByHand, c.Out.Party)
		}
	}
	if n := all.Failed + all.Cancelled; n > 0 {
		return fmt.Errorf("%d of %d payments failed", n, len(all.Children))
	}
	return nil
}

func (sl *selling) giveAllBack(ctx workflow.Ctx) error {
	var items []GiveBack
	for _, sh := range sl.order {
		if sh.state == sharePaid {
			items = append(items, GiveBack{Charge: sh.charge, Group: sl.id, Party: sh.ID})
		}
	}
	back, err := workflow.Spawn(ctx, "give-back", sl.a.refund, items)
	if err != nil {
		return err
	}
	return sl.byHand(workflow.Wait(ctx, "all-back", back.Done()))
}

// shareOut pays each buyer a part of what the harvest brought, and settles each correction
// that comes within a week of the last weight.
func (sl *selling) shareOut(ctx workflow.Ctx) error {
	w, _, err := sl.nextWeight(ctx, nil)
	if err != nil {
		return err
	}
	got := 0
	for round := 1; ; round++ {
		part := w.Kilos * w.CentsPerKilo / sl.count(sharePaid)
		if err := sl.settleTo(ctx, part-got, round); err != nil {
			return err
		}
		got = part
		at, err := sl.a.now(ctx, fmt.Sprint("shared-", round))
		if err != nil {
			return err
		}
		over, err := workflow.Spawn(ctx, "corrections-end", sl.a.alarm, []time.Time{at.Add(correctFor)})
		if err != nil {
			return err
		}
		var more bool
		if w, more, err = sl.nextWeight(ctx, &over); err != nil || !more {
			return err
		}
	}
}

// nextWeight waits for a weight, and for over when it is given. Whoever wants to leave now
// hears that it is too late.
func (sl *selling) nextWeight(ctx workflow.Ctx, over *workflow.Group[bool]) (Weight, bool, error) {
	type step struct {
		w    *Weight
		over bool
	}
	cases := []workflow.Case[step]{
		workflow.On(weighed, func(_ workflow.Ctx, w Weight) (step, error) { return step{w: &w}, nil }),
		workflow.On(leave, func(ctx workflow.Ctx, r update.Request[string]) (step, error) {
			sh := sl.by[r.Body]
			_, err := update.Reply(ctx, r, func(context.Context, string) (bool, error) { return sh != nil && sh.state == shareLeft, nil })
			return step{}, err
		}),
	}
	if over != nil {
		cases = append(cases, workflow.On(over.Done(), func(workflow.Ctx, workflow.GroupResult[bool]) (step, error) { return step{over: true}, nil }))
	}
	for {
		s, err := workflow.Select(ctx, "weight", cases...)
		if err != nil || s.over {
			return Weight{}, false, err
		}
		if s.w != nil {
			return *s.w, true, nil
		}
	}
}

// settleTo pays each buyer cents more, or claims them when it is below 0.
func (sl *selling) settleTo(ctx workflow.Ctx, cents, round int) error {
	if cents == 0 {
		return nil
	}
	id, flow := "share-out", sl.a.pay
	if cents < 0 {
		id, flow, cents = "claim", sl.a.take, -cents
	}
	var items []Money
	for _, sh := range sl.order {
		if sh.state == sharePaid {
			items = append(items, Money{Account: sh.Account, Cents: cents, Group: sl.id, Party: sh.ID, Round: round})
		}
	}
	all, err := workflow.Spawn(ctx, id, flow, items)
	if err != nil {
		return err
	}
	return sl.byHand(workflow.Wait(ctx, id+"-done", all.Done()))
}

// Sales are found by name in the app's own table, and their runs are spoken to by id: the
// name is free again for a new run after a sale was undone.
const (
	saleOpen    = "open"
	saleUndoing = "undoing"
	saleUndone  = "undone"
)

// openSale opens a sale. The same request sent twice is one sale; a name whose sale was
// undone may be used again.
func (a *App) openSale(ctx context.Context, s Sale) (run workflow.RunID, isNew bool, err error) {
	err = a.tx(ctx, func(tx *sql.Tx) error {
		var state string
		var old Sale
		err := tx.QueryRowContext(ctx, `SELECT run, state, shares, cents FROM sales WHERE name = ?`, s.Name).Scan(&run, &state, &old.Shares, &old.Cents)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err == nil && state != saleUndone {
			if old.Shares != s.Shares || old.Cents != s.Cents || state != saleOpen {
				return errConflict
			}
			return nil
		}
		h, err := a.sale.Start(ctx, a.eng.Tx(tx), s, workflow.Key("sale/"+s.Name), workflow.Labels(map[string]string{saleLabel: s.Name}))
		if err != nil {
			return err
		}
		run, isNew = h.Ref().ID, true
		_, err = tx.ExecContext(ctx, `INSERT INTO sales (name, run, state, shares, cents) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT (name) DO UPDATE SET run = excluded.run, state = excluded.state, shares = excluded.shares, cents = excluded.cents`,
			s.Name, run, saleOpen, s.Shares, s.Cents)
		return err
	})
	a.eng.Wake()
	return run, isNew, err
}

var (
	errConflict = errors.New("the same name with something else in it")
	errFull     = errors.New("every share is taken")
)

// saleRun is the run of the sale that has this name now.
func (a *App) saleRun(ctx context.Context, name string) (ref workflow.RunRef, state string, shares int, err error) {
	ref.Flow = a.sale.Name()
	err = a.db.QueryRowContext(ctx, `SELECT run, state, shares FROM sales WHERE name = ?`, name).Scan(&ref.ID, &state, &shares)
	return ref, state, shares, err
}

// joinSale gives a buyer a seat and tells the sale. The seat's row says at once whether there
// is one, and the request's own id makes two sends one.
func (a *App) joinSale(ctx context.Context, sale, request string, b Buyer) error {
	ref, _, shares, err := a.saleRun(ctx, sale)
	if err != nil {
		return err
	}
	_, err = a.db.ExecContext(ctx, `INSERT INTO seats (run, buyer) SELECT ?, ? WHERE (SELECT count(*) FROM seats WHERE run = ?) < ? ON CONFLICT DO NOTHING`,
		ref.ID, b.ID, ref.ID, shares)
	if err != nil {
		return err
	}
	var n int
	if err := a.db.QueryRowContext(ctx, `SELECT count(*) FROM seats WHERE run = ? AND buyer = ?`, ref.ID, b.ID).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return errFull
	}
	return workflow.Send(ctx, a.eng, ref, join, b, workflow.DeliveryID("join/"+request))
}

// leaveSale asks the sale to let a buyer go, and says whether the buyer is out.
func (a *App) leaveSale(ctx context.Context, sale, buyer string) (bool, error) {
	ref, _, _, err := a.saleRun(ctx, sale)
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return update.Ask[string, bool](ctx, a.host(), ref, leave, buyer, update.Poll(50*time.Millisecond))
}

// weigh tells a sale what its harvest weighed. A second weight corrects the first.
func (a *App) weigh(ctx context.Context, sale, request string, w Weight) error {
	ref, _, _, err := a.saleRun(ctx, sale)
	if err != nil {
		return err
	}
	return workflow.Send(ctx, a.eng, ref, weighed, w, workflow.DeliveryID("weight/"+request))
}
