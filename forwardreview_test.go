package workflow_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// chargeThen is an order that pays, finds no courier, and calls refund.
func (z *scripted) chargeThen(undo func(ctx workflow.Ctx, v string) error) workflow.Flow[string, string] {
	return workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := z.do(ctx, "card", v); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := z.step(ctx, "courier"); err != nil {
			if e := undo(workflow.Compensating(ctx, ref), v); e != nil {
				return "", errors.Join(err, e)
			}
			return "", err
		}
		return "shipped", nil
	})
}

// A refund flow made again continues as new before it makes its refund again.
// The next generation refunds under a key of its own.
func TestForwardRefundOfALaterGeneration(t *testing.T) {
	z := newScripted(t)
	self := workflow.Ref[string, string]("refund")
	refund := workflow.Define("refund", func(ctx workflow.Ctx, v string) (string, error) {
		list, err := z.step(ctx, "list"+v) // what this page has to refund
		if err != nil {
			return "", err
		}
		if list != "" {
			if _, err := z.do(ctx, "back", list); err != nil {
				return "", err
			}
		}
		if v == "1" {
			return "", self.ContinueAsNew(ctx, "2")
		}
		return "", nil
	})
	order := z.chargeThen(func(ctx workflow.Ctx, v string) error {
		_, err := workflow.Call(ctx, "refund", refund, "1")
		return err
	})
	z.script("courier", "no")
	z.script("list1", "90", "") // the second time the first page is empty
	z.script("list2", "90")     // and the payment is on the second
	z.script("back", "made, lost")
	_, _ = z.run(order)
	if err := z.reset(journal.ResetRequest{From: "refund#0"}); err != nil {
		t.Fatal(err)
	}
	_, _ = z.run(order)
	v, _ := z.st.View(bg, "o")
	if n := z.count("back 90"); n != 1 {
		t.Errorf("refunded %d times, the order is %s: %v\n%s", n, v.Status, v.Err, z.dump())
	}
}

// A refund flow made again leaves its refund out and says so; the order gives
// a credit instead, beside a refund that happened.
func TestForwardRefundLeftOutThenAnotherOne(t *testing.T) {
	z := newScripted(t)
	refund := workflow.Define("refund", func(ctx workflow.Ctx, v string) (string, error) {
		bank, err := z.step(ctx, "bank")
		if err != nil || bank == "closed" {
			return "closed", err
		}
		return z.do(ctx, "back", v)
	})
	order := z.chargeThen(func(ctx workflow.Ctx, v string) error {
		how, err := workflow.Call(ctx, "refund", refund, v)
		if err == nil && how == "closed" {
			_, err = z.do(ctx, "credit", v)
		}
		return err
	})
	z.script("courier", "no")
	z.script("bank", "open", "closed")
	z.script("back", "made, lost")
	_, _ = z.run(order)
	if err := z.reset(journal.ResetRequest{From: "refund#0"}); err != nil {
		t.Fatal(err)
	}
	_, _ = z.run(order)
	v, _ := z.st.View(bg, "o")
	if n := z.count("back 1") + z.count("credit 1"); n != 1 {
		t.Errorf("card 1 was given back %d times, the order is %s: %v\n%s", n, v.Status, v.Err, z.dump())
	}
}

// The same, and the refund never happened: the list says it was given back.
func TestForwardRefundLeftOutIsNotGivenBack(t *testing.T) {
	z := newScripted(t)
	refund := workflow.Define("refund", func(ctx workflow.Ctx, v string) (string, error) {
		bank, err := z.step(ctx, "bank")
		if err != nil || bank == "closed" {
			return "closed", err
		}
		return z.do(ctx, "back", v)
	})
	order := z.chargeThen(func(ctx workflow.Ctx, v string) error {
		_, err := workflow.Call(ctx, "refund", refund, v)
		return err
	})
	z.script("courier", "no")
	z.script("bank", "open", "closed")
	z.script("back", "lost")
	_, _ = z.run(order)
	if err := z.reset(journal.ResetRequest{From: "refund#0"}); err != nil {
		t.Fatal(err)
	}
	_, _ = z.run(order)
	_, err := z.plan(journal.ResetRequest{From: "courier#0"})
	var no *journal.ForwardError
	if !errors.As(err, &no) {
		t.Fatal(err)
	}
	for _, e := range no.Effects {
		if e.Key == "card#0" && e.State == journal.EffectGivenBack && z.count("back 1") == 0 {
			t.Errorf("nobody ever got the money back, and the list says %q", e)
		}
	}
}

// The refund was a plain job that sent its body's key, and its next version saves
// it as a call, or the other way round: the key is another one, so it stops before
// it sends anything.
func TestForwardRefundJobThatBecameAFlow(t *testing.T) {
	for _, back := range []bool{false, true} {
		z := newScripted(t)
		job := workflow.Define("refund", func(ctx workflow.Ctx, v string) (string, error) { return z.act(ctx, "back", v) })
		flow := workflow.Define("refund", func(ctx workflow.Ctx, v string) (string, error) { return z.do(ctx, "back", v) })
		refund, next := job, flow
		if back {
			refund, next = flow, job
		}
		order := z.chargeThen(func(ctx workflow.Ctx, v string) error {
			_, err := workflow.Call(ctx, "refund", refund, v)
			return err
		})
		z.script("courier", "no")
		z.script("back", "made, lost")
		_, _ = z.run(order)
		was := refund
		refund = next
		if err := z.reset(journal.ResetRequest{From: "refund#0"}); err != nil {
			t.Fatal(err)
		}
		_, _ = z.run(order)
		v, _ := z.st.View(bg, "o")
		if n := z.count("back 1"); n != 1 || v.Status != journal.RunChanged {
			t.Errorf("a flow first %v: refunded %d times, the order is %s: %v\n%s", back, n, v.Status, v.Err, z.dump())
		}
		refund = was // rolled back, it is the same refund under the same key
		if err := z.reset(journal.ResetRequest{From: "refund#0"}); err != nil {
			t.Fatal(err)
		}
		_, _ = z.run(order)
		if v, _ := z.st.View(bg, "o"); z.count("back 1") != 1 || v.Status == journal.RunChanged {
			t.Errorf("a flow first %v, rolled back: the order is %s: %v\n%s", back, v.Status, v.Err, z.dump())
		}
	}
}

// A resume makes the refund again only where the path comes to it: the way on
// says that it takes code whose path does.
func TestForwardResumeSaysWhatItNeeds(t *testing.T) {
	z := newScripted(t)
	order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := z.do(ctx, "seat", v); err != nil {
			return "", err
		}
		seat, _ := workflow.LastCall(ctx)
		if _, err := z.do(ctx, "card", v); err != nil {
			return "", err
		}
		card, _ := workflow.LastCall(ctx)
		if _, err := z.step(ctx, "courier"); err != nil {
			_, _ = z.do(workflow.Compensating(ctx, seat), "release", v)
			much, e := z.step(ctx, "amount")
			if e != nil {
				return "", e
			}
			_, _ = z.do(workflow.Compensating(ctx, card), "refund", much)
			return "", err
		}
		return "", nil
	})
	z.script("courier", "no")
	z.script("release", "lost")
	z.script("amount", "90", "no")
	z.script("refund", "lost")
	_, _ = z.run(order)
	if err := z.reset(journal.ResetRequest{From: "release#0"}); err != nil {
		t.Fatal(err)
	}
	_, _ = z.run(order) // the release is done, and the amount cannot be read
	_, err := z.plan(journal.ResetRequest{From: "amount#0"})
	if !strings.Contains(fmt.Sprint(err), "resume the run on code whose path makes refund#0 again") {
		t.Fatalf("no such way: %v", err)
	}
	_, _ = z.run(order) // RunInline with its id resumes it, on code that does not
	if v, _ := z.st.View(bg, "o"); z.count("refund 90") != 0 || v.Status == journal.RunDone {
		t.Errorf("the run is %s\n%s", v.Status, z.dump())
	}
}

// A refund flow of two generations was declined: it gave nothing back. The
// plan allows a reset over it, as the text says, and the write that makes the
// refund again stops the order.
func TestForwardDeclinedRefundOfTwoGenerations(t *testing.T) {
	z := newScripted(t)
	self := workflow.Ref[string, string]("refund")
	look := workflow.Define("look", func(ctx workflow.Ctx, v string) (string, error) { return z.step(ctx, "look") })
	refund := workflow.Define("refund", func(ctx workflow.Ctx, v string) (string, error) {
		if _, err := z.step(ctx, "page"); err != nil {
			return "", err
		}
		if v == "1" {
			return "", self.ContinueAsNew(ctx, "2")
		}
		if _, err := workflow.Call(ctx, "look", look, v); err != nil {
			return "", err
		}
		return z.do(ctx, "back", v)
	})
	order := z.chargeThen(func(ctx workflow.Ctx, v string) error {
		_, err := workflow.Call(ctx, "refund", refund, "1")
		return err
	})
	z.script("courier", "no", "no")
	z.script("back", "no")
	_, _ = z.run(order)
	if v, _ := z.st.View(bg, "o"); !v.Records[2].Declined() {
		t.Fatalf("not declined: %+v", v.Records[2])
	}
	if err := z.reset(journal.ResetRequest{From: "courier#0"}); err != nil {
		t.Fatalf("a reset over a declined compensation is refused: %v", err)
	}
	_, _ = z.run(order)
	if v, _ := z.st.View(bg, "o"); v.Status == journal.RunChanged {
		t.Errorf("the plan said yes, and the write stops: %v\n%s", v.Err.Msg, z.dump())
	}
}
