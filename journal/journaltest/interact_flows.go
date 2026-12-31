package journaltest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow"
)

var (
	numbers = workflow.NewSignal[int]("n")
	halt    = workflow.NewSignal[string]("halt")
)

// bankFlows are the children a program starts.
type bankFlows struct {
	child, deep, wide, again, cards, swap, job, parcel, stoppable, renew, shelf, unbook workflow.Flow[string, string]
}

func (b *bank) flows() bankFlows {
	child := b.childFlow()
	return bankFlows{
		child:     child,
		deep:      b.deepFlow(child),
		wide:      b.wideFlow(child),
		again:     b.againFlow(),
		cards:     b.cardsFlow(),
		swap:      b.swapFlow(),
		job:       b.jobFlow(),
		parcel:    b.parcelFlow(),
		stoppable: b.stoppableFlow(),
		renew:     b.renewFlow(),
		shelf:     b.shelfFlow(),
		unbook:    b.unbookFlow(),
	}
}

// childFlow has two effects, and a saga over the first.
func (b *bank) childFlow() workflow.Flow[string, string] {
	return workflow.Define("interact-child", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := b.pay(ctx, "child", in)
		if err != nil {
			return out, err
		}
		call, _ := workflow.LastCall(ctx)
		ship, err := b.pay(ctx, "ship", in+" ship")
		if err != nil {
			_, uerr := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), b.owed("charge", in, out), b.refunds())
			return "", errors.Join(err, uerr)
		}
		out += "+" + ship // whoever undoes this child undoes both
		if !strings.Contains(in, "waits") {
			return out, nil
		}
		_, err = workflow.Wait(ctx, "w", numbers)
		return out, err
	}, workflow.Accepts(numbers))
}

// deepFlow has a child of its own, and a saga over it.
func (b *bank) deepFlow(child workflow.Flow[string, string]) workflow.Flow[string, string] {
	return workflow.Define("interact-deep", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Call(ctx, "inner", child, in+" inner")
		if err != nil {
			return out, err
		}
		call, _ := workflow.LastCall(ctx)
		last, err := b.pay(ctx, "last", in+" last")
		if err != nil {
			_, uerr := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), out, b.refunds())
			return "", errors.Join(err, uerr)
		}
		return out + "+" + last, nil
	})
}

// wideFlow has children of its own, all or nothing.
func (b *bank) wideFlow(child workflow.Flow[string, string]) workflow.Flow[string, string] {
	return workflow.Define("interact-wide", func(ctx workflow.Ctx, in string) (string, error) {
		g, err := workflow.Spawn(ctx, "each", child, []string{in + " one", in + " two"})
		if err != nil {
			return "", err
		}
		r, err := workflow.Wait(ctx, "all", g.Done())
		if err != nil {
			return "", err
		}
		if r.Failed+r.Cancelled > 0 {
			return "", fmt.Errorf("%d of a child's children failed", r.Failed+r.Cancelled)
		}
		return r.Children[0].Out + "+" + r.Children[1].Out, nil
	})
}

// againFlow has two generations, each with a saga over what it made. The first goes on
// whatever became of its refund; the second carries what the first kept.
func (b *bank) againFlow() workflow.Flow[string, string] {
	self := workflow.Ref[string, string]("interact-again")
	return workflow.Define("interact-again", func(ctx workflow.Ctx, in string) (string, error) {
		in, before, second := strings.Cut(in, "|")
		order := in + " first"
		if second { // another start of this generation is another request
			order = in + " after " + before
		}
		out, err := b.pay(ctx, "part", order)
		if err != nil {
			return "", err
		}
		call, _ := workflow.LastCall(ctx)
		if err := b.print(ctx, "label"); err != nil {
			_, uerr := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), b.owed("charge", order, out), b.refunds())
			if second {
				return "", errors.Join(err, uerr)
			}
			if uerr == nil {
				out = ""
			} // else it may stand, and whoever undoes this child undoes it too
		}
		if !second {
			return "", self.ContinueAsNew(ctx, in+"|"+out)
		}
		return strings.TrimPrefix(before+"+"+out, "+"), nil
	})
}

// cardsFlow takes a second card when the receipt of the first one fails: it gives back
// what it took, and ends done.
func (b *bank) cardsFlow() workflow.Flow[string, string] {
	return workflow.Define("interact-cards", func(ctx workflow.Ctx, in string) (string, error) {
		for _, card := range []string{"A", "B"} {
			out, err := b.pay(ctx, "card", in+" card "+card)
			if err != nil {
				return "", err
			}
			call, _ := workflow.LastCall(ctx)
			if err := b.print(ctx, "receipt-"+card); err == nil {
				return out, nil
			}
			if _, err := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), b.owed("charge", in+" card "+card, out), b.refunds()); err != nil {
				return "", err
			}
		}
		return "", errors.New("both cards failed")
	})
}

// swapFlow gives its first charge back whatever happens, charges again, and ends done.
func (b *bank) swapFlow() workflow.Flow[string, string] {
	return workflow.Define("interact-swap", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := b.pay(ctx, "card", in+" card A")
		if err != nil {
			return "", err
		}
		call, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), b.owed("charge", in+" card A", out), b.refunds()); err != nil {
			return "", err
		}
		return b.pay(ctx, "card", in+" card B")
	})
}

// jobFlow is a plain job: its body charges by itself, under the key of the body.
func (b *bank) jobFlow() workflow.Flow[string, string] {
	return workflow.Define("interact-job", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := b.charge().Run(ctx, in)
		if errors.Is(err, errClosed) {
			b.mu.Lock()
			defer b.mu.Unlock()
			b.closed["charge"]-- // no Do said it
			b.closed["job"]++
		}
		return out, err
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 2, Initial: time.Second}))
}

// parcelFlow is paid first and finds a courier then. For half of the orders it gives the money
// back itself when no courier goes there.
func (b *bank) parcelFlow() workflow.Flow[string, string] {
	return workflow.Define("interact-parcel", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := b.pay(ctx, "card", in+" card")
		if err != nil {
			return "", err
		}
		card, _ := workflow.LastCall(ctx)
		no := b.courier(ctx)
		if no == nil || b.owed("charge", in, out) != out {
			return out, no
		}
		if _, err := workflow.Do(workflow.Compensating(ctx, card), "undo", b.refund(), out, b.refunds()); err != nil {
			return "", err
		}
		return "", no
	})
}

// renewFlow charges in its second generation, for one order whatever the first handed over:
// the day it read, which is another one when the first runs again.
func (b *bank) renewFlow() workflow.Flow[string, string] {
	self := workflow.Ref[string, string]("interact-renew")
	return workflow.Define("interact-renew", func(ctx workflow.Ctx, in string) (string, error) {
		order, _, second := strings.Cut(in, "|")
		look := func(id string, days int) (int, error) {
			return workflow.Run(ctx, id, func(context.Context) (int, error) {
				b.mu.Lock()
				defer b.mu.Unlock()
				if !b.chaos {
					return days - 1, nil
				}
				return b.renewing.IntN(days), nil
			}, workflow.ReadOnly())
		}
		if !second {
			day, err := look("day", 3)
			if err != nil {
				return "", err
			}
			return "", self.ContinueAsNew(ctx, fmt.Sprintf("%s|%d", order, day))
		}
		out, err := b.pay(ctx, "renewal", order+renewal)
		if err != nil {
			return "", err
		}
		if letter, err := look("letter", 2); err != nil || letter == 0 { // nothing is given back
			return "", errors.Join(err, workflow.Permanent(errors.New("the letter is lost")))
		}
		return out, nil
	})
}

// renewal ends the order that a renewal is charged for.
const renewal = " renewal"

// stoppableFlow waits, and tidies up when it is asked to stop.
func (b *bank) stoppableFlow() workflow.Flow[string, string] {
	return workflow.Define("interact-stoppable", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := b.pay(ctx, "seat", in)
		if err != nil {
			return "", err
		}
		call, _ := workflow.LastCall(ctx)
		return workflow.Select(ctx, "paid-or-stop",
			workflow.On(numbers, func(workflow.Ctx, int) (string, error) { return out, nil }),
			workflow.On(halt, func(ctx workflow.Ctx, why string) (string, error) {
				_, err := workflow.Do(workflow.Compensating(ctx, call), "release", b.refund(), b.owed("charge", in, out), b.refunds())
				return "stopped: " + why, err
			}))
	}, workflow.Accepts(numbers, halt))
}

// unbookFlow is a compensation that is itself a child, with work after the refund: in
// the same generation, or in one that fails on its own.
func (b *bank) unbookFlow() workflow.Flow[string, string] {
	rest := workflow.Ref[string, string]("interact-unbook")
	return workflow.Define("interact-unbook", func(ctx workflow.Ctx, in string) (string, error) {
		in, _, second := strings.Cut(in, "|")
		if second {
			if b.unlucky() {
				return "", workflow.Permanent(errors.New("no such mailbox"))
			}
			return b.pay(ctx, "mail", in+" mail")
		}
		// the mail names what was given back: the refund of another charge of the
		// same order has a mail of its own
		out, err := workflow.Do(ctx, "undo", b.refund(), in, b.refunds())
		switch {
		case err != nil || len(in)%3 == 0:
			return out, err
		case len(in)%3 == 1:
			return b.pay(ctx, "mail", out+" mail")
		}
		return "", rest.ContinueAsNew(ctx, out+"|mail")
	})
}

// shelfFlow looks whether the thing is there, and charges for it. After a reset it may be
// sold out before the charge is asked for again. When the card is refused that had paid
// before, half of the stories go on with another card, and the child ends done. When the
// box is lost it gives the money back itself, and that may be refused.
func (b *bank) shelfFlow() workflow.Flow[string, string] {
	return workflow.Define("interact-shelf", func(ctx workflow.Ctx, in string) (string, error) {
		if err := b.look(ctx, "stock", errors.New("sold out")); err != nil {
			return "", err
		}
		out, err := b.pay(ctx, "card", in+" card A")
		if err == nil {
			card, _ := workflow.LastCall(ctx)
			lost := b.look(ctx, "box", errors.New("the box is lost"))
			if lost == nil {
				return out, nil
			}
			_, err := workflow.Do(workflow.Compensating(ctx, card), "undo", b.refund(), out, b.refunds())
			return "", errors.Join(lost, err)
		}
		if !b.twoCards || !strings.Contains(err.Error(), "but an earlier attempt did it") {
			return "", err
		}
		b.mu.Lock()
		b.otherCard++
		b.mu.Unlock()
		return b.pay(ctx, "other-card", in+" card B")
	})
}

// look is a call that changes nothing, and says no for good now and then.
func (b *bank) look(ctx workflow.Ctx, id string, no error) error {
	_, err := workflow.Run(ctx, id, func(context.Context) (bool, error) {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.chaos && b.shelf.IntN(3) == 0 {
			return false, workflow.Permanent(no)
		}
		return true, nil
	}, workflow.ReadOnly())
	return err
}
