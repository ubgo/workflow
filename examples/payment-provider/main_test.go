package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/workflowtest"
)

// TestOutput holds the program to output.txt, whose parts the page shows.
func TestOutput(t *testing.T) {
	var got bytes.Buffer
	if err := run(t.Context(), &got); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile("output.txt")
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	for line := range strings.Lines(string(b)) {
		if !strings.HasPrefix(line, "# snippet:") {
			want.WriteString(line)
		}
	}
	if got.String() != want.String() {
		t.Fatalf("got:\n%s\nwant:\n%s", &got, &want)
	}
}

type chargeAction = workflow.Action[ChargeInput, string]

// snippet:once
// paidOnce loses the first reply, lets the action try again, and counts.
func paidOnce(t *testing.T, action func(*provider) chargeAction) error {
	d := open(t.Context(), io.Discard, t.TempDir())
	d.p.faults = []fault{loseReply}
	id, err := d.run("", Pay(action(d.p), workflow.Retry(policy)))
	if err != nil {
		return err
	}
	if n := d.p.taken(); n != 1 || id != "ch_1" {
		return fmt.Errorf("alice paid %d times, and the flow knows only %s", n, id)
	}
	return nil
}

func TestALostReplyIsPaidOnce(t *testing.T) {
	if err := paidOnce(t, func(p *provider) chargeAction { return Charge{p: p} }); err != nil {
		t.Fatal(err)
	}
}

// snippet:end

// snippet:nokey
// noKey is Charge with one mistake: it does not send the key.
type noKey struct{ Charge }

func (c noKey) Run(ctx context.Context, in ChargeInput) (string, error) {
	return c.p.createCharge("", chargeParams{Order: in.Order, Card: in.Card, Cents: in.Cents})
}

func TestTheTestFindsAMissingKey(t *testing.T) {
	err := paidOnce(t, func(p *provider) chargeAction { return noKey{Charge{p: p}} })
	if err == nil || err.Error() != "alice paid 2 times, and the flow knows only ch_2" {
		t.Fatal("a charge without a key passed:", err)
	}
}

// snippet:end

func TestLateChargeIsPaidOnce(t *testing.T) {
	if err := paidOnce(t, func(p *provider) chargeAction { return LateCharge{Charge{p: p}} }); err != nil {
		t.Fatal(err)
	}
}

// Every answer of the provider: does the call go on trying, does it end as a
// definite no, and is the money taken once?
func TestWhichErrorIsWhich(t *testing.T) {
	for name, c := range map[string]struct {
		card   string
		faults []fault
		want   string // the result, or the end of the error
		no     bool   // a definite no
		paid   int
		waited time.Duration
	}{
		"fine":              {want: "ch_1", paid: 1},
		"declined":          {card: "card_empty", want: "402 card_declined", no: true},
		"rate limit":        {faults: []fault{busy}, want: "ch_1", paid: 1, waited: 30 * time.Second},
		"500 before":        {faults: []fault{failBefore}, want: "500 internal_error (a saved answer)", no: true, waited: 2 * time.Second},
		"500 after":         {faults: []fault{failAfter}, want: "ch_1", paid: 1},
		"declined and lost": {card: "card_empty", faults: []fault{loseReply}, want: "402 card_declined (a saved answer)", no: true, waited: 2 * time.Second},
		"never an answer":   {faults: []fault{loseReply, loseReply, loseReply, loseReply, loseReply, loseReply}, want: "the connection broke before the answer came", paid: 1, waited: 62 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			d := open(t.Context(), io.Discard, "")
			d.p.faults = c.faults
			o, start := alice, d.clk.Now()
			if c.card != "" {
				o.Card = c.card
			}
			var no bool
			fl := workflow.Define("pay", func(ctx workflow.Ctx, o Order) (string, error) {
				id, err := workflow.Do(ctx, "charge", Charge{p: d.p}, ChargeInput{Order: o.ID, Card: o.Card, Cents: o.Cents}, workflow.Retry(policy))
				no = workflow.IsPermanent(err)
				return id, err
			})
			got, err := workflow.RunInline(t.Context(), fl, o, workflow.Clock(d.clk))
			if err != nil {
				got = err.Error()
			}
			if !strings.HasSuffix(got, c.want) || no != c.no || d.p.taken() != c.paid || d.clk.Now().Sub(start) != c.waited {
				t.Errorf("%q, a definite no: %v, paid %d, waited %v", got, no, d.p.taken(), d.clk.Now().Sub(start))
			}
		})
	}
}

// A deploy changes the text on the card statement between two tries: the key
// is used with another body, but the first request did take the money.
func TestTheSameKeyWithAnotherBody(t *testing.T) {
	d := open(t.Context(), io.Discard, t.TempDir())
	d.p.faults = []fault{loseReply}
	_, _ = d.run("", Pay(Charge{p: d.p, statement: "ACME"}))
	id, err := d.run("", Pay(Charge{p: d.p, statement: "ACME LAMPS"}), workflow.ResetFrom("charge#0"))
	if err != nil || id != "ch_1" || d.p.taken() != 1 {
		t.Fatal(id, err, d.p.taken())
	}

	d = open(t.Context(), io.Discard, t.TempDir())
	d.p.faults = []fault{failBefore} // here it did not
	_, _ = d.run("", Pay(Charge{p: d.p, statement: "ACME"}))
	_, err = d.run("", Pay(Charge{p: d.p, statement: "ACME LAMPS"}), workflow.ResetFrom("charge#0"))
	if err == nil || !strings.Contains(err.Error(), codeKeyReused) || workflow.IsPermanent(err) {
		t.Fatal("a no about the second request is no answer about the first:", err)
	}
	// With the old text the key is good again: it brings back its own answer,
	// which says that nothing was done, and the next reset is a fresh try.
	_, _ = d.run("", Pay(Charge{p: d.p, statement: "ACME"}), workflow.ResetFrom("charge#0"))
	if id, err := d.run("", Pay(Charge{p: d.p, statement: "ACME LAMPS"}), workflow.ResetFrom("charge#0")); err != nil || d.p.taken() != 1 {
		t.Fatal(id, err, d.p.taken())
	}
}

// Once a charge was given back, the run takes no reset that would make it
// again. A new run charges the order again, and must not find the old charge,
// also when the provider breaks: the key tells them apart.
func TestANewChargeAfterARefund(t *testing.T) {
	d := open(t.Context(), io.Discard, t.TempDir())
	courier := &Courier{noDriver}
	sell := Sell(d.p, courier)
	_, _ = d.run("", sell)
	courier.down = nil
	if _, err := d.run("", sell, workflow.ResetFrom("charge#0")); !errors.Is(err, workflow.ErrMisuse) || d.p.taken() != 1 {
		t.Fatal("a reset over the refund:", err, d.p.taken())
	}
	d.p.faults = []fault{failBefore}
	if out, err := d.run("", sell, workflow.RunIDOf("order-17-again")); err == nil || d.p.taken() != 1 {
		t.Fatal("a lamp for a charge that was given back:", out, d.p.taken())
	}
	out, err := d.run("", sell, workflow.RunIDOf("order-17-again"), workflow.ResetFrom("charge#0"))
	if err != nil || d.p.taken() != 2 || len(d.p.refunds) != 1 {
		t.Fatal(out, err, d.p.taken(), len(d.p.refunds))
	}
}

// The refund went through, nobody heard of it, and the provider forgot the
// key. Or a person gave the money back by hand. Asked again, it is done.
func TestARefundThatWasMadeIsDone(t *testing.T) {
	for _, reached := range []bool{true, false} {
		d := open(t.Context(), io.Discard, t.TempDir())
		sell := Sell(d.p, &Courier{noDriver})
		first := loseReply
		if !reached {
			first = failBefore
		}
		d.p.faults = []fault{fine, first, loseReply, loseReply, loseReply, loseReply, loseReply}
		_, err := d.run("", sell)
		if err == nil || !strings.Contains(err.Error(), "refund#0") {
			t.Fatal(err)
		}
		if !reached {
			d.p.refunds = append(d.p.refunds, payment{ID: "re_hand", Of: "ch_1", Cents: 4000})
		}
		d.clk.Advance(72 * time.Hour)
		_, err = d.run("", sell, workflow.ResetFrom("refund#0"))
		if err == nil || strings.Contains(err.Error(), "refund#0") || len(d.p.refunds) != 1 {
			t.Fatal(err, d.p.refunds)
		}
	}
}

// Days later the provider refuses for another reason, but the first request
// did the work: it is no refusal.
func TestALateNoIsNotBelieved(t *testing.T) {
	d := open(t.Context(), io.Discard, t.TempDir())
	sell := Sell(d.p, &Courier{noDriver})
	d.p.faults = []fault{fine, loseReply, loseReply, loseReply, loseReply, loseReply, loseReply}
	_, _ = d.run("", sell)
	d.clk.Advance(72 * time.Hour)
	d.p.closed = true
	if _, err := d.run("", sell, workflow.ResetFrom("refund#0")); err == nil || strings.Contains(err.Error(), "refund#0") {
		t.Fatal(err)
	}
}

// A run that was stopped tries again by itself when it goes on, however late.
func TestAStoppedRunLooksFirst(t *testing.T) {
	d := open(t.Context(), io.Discard, t.TempDir())
	d.p.faults = []fault{loseReply}
	ctx, stop := context.WithCancel(t.Context())
	d.ctx = ctx
	_, _ = d.run("", Pay(stops{LateCharge{Charge{p: d.p}}, stop}, workflow.Retry(policy)))
	d.ctx = t.Context()
	d.clk.Advance(72 * time.Hour)
	if id, err := d.run("", Pay(LateCharge{Charge{p: d.p}})); id != "ch_1" || d.p.taken() != 1 { // no policy, so no Until
		t.Fatal(id, err, d.p.taken())
	}

	// With Until, not even an action that does not look asks again by itself.
	d = open(t.Context(), io.Discard, t.TempDir())
	d.p.faults = []fault{loseReply}
	d.ctx, stop = context.WithCancel(t.Context())
	_, _ = d.run("", Pay(stops{LateCharge{Charge{p: d.p}}, stop}, workflow.Retry(policy)))
	d.ctx = t.Context()
	d.clk.Advance(72 * time.Hour)
	if id, err := d.run("", Pay(Charge{p: d.p}, workflow.Retry(policy))); err == nil || !strings.Contains(err.Error(), "nobody knows") || d.p.taken() != 1 {
		t.Fatal(id, err, d.p.taken())
	}

	// The same, but a person gave the money back meanwhile.
	d = open(t.Context(), io.Discard, t.TempDir())
	d.p.faults = []fault{loseReply}
	_, _ = d.run("", Pay(LateCharge{Charge{p: d.p}}))
	d.p.refunds = append(d.p.refunds, payment{ID: "re_hand", Of: "ch_1", Cents: 4000})
	_, err := d.run("", Pay(LateCharge{Charge{p: d.p}}), workflow.ResetFrom("charge#0"))
	if err == nil || !strings.Contains(err.Error(), "ch_1 is refunded") || workflow.IsPermanent(err) || d.p.taken() != 1 {
		t.Fatal("a lamp for a charge that was given back:", err, d.p.taken())
	}
}

// stops ends the process after the first try.
type stops struct {
	LateCharge
	stop func()
}

func (s stops) Run(ctx context.Context, in ChargeInput) (string, error) {
	defer s.stop()
	return s.LateCharge.Run(ctx, in)
}

// A transfer that is on its way is not a no: the reset must not send another.
func TestAPendingPaymentIsNoRefusal(t *testing.T) {
	d := open(t.Context(), io.Discard, "")
	d.p.faults = []fault{failAfter}
	o := alice
	o.Card = "bank_alice"
	id, err := workflow.RunInline(t.Context(), Pay(Charge{p: d.p}, workflow.Retry(policy)), o, workflow.Clock(d.clk))
	if id != "ch_1" || err != nil || d.p.taken() != 1 {
		t.Fatal(id, err, d.p.taken())
	}
}

// The courier's reply is lost, so the parcel may be on its way: no refund.
func TestNoRefundWhenNobodyKnows(t *testing.T) {
	d := open(t.Context(), io.Discard, t.TempDir())
	courier := &Courier{errors.New("the connection broke")}
	if _, err := d.run("", Sell(d.p, courier)); err == nil || len(d.p.refunds) != 0 {
		t.Fatal(err, d.p.refunds)
	}
	courier.down = nil
	if out, err := d.run("", Sell(d.p, courier), workflow.ResetFrom("courier#0")); err != nil || d.p.taken() != 1 {
		t.Fatal(out, err, d.p.taken())
	}
}

// A colleague gave back a part, or the refunds cannot be read: the refund is
// not done, and only a clear answer makes the refusal a no.
func TestAPartIsNotTheRefund(t *testing.T) {
	d := open(t.Context(), io.Discard, "")
	d.p.charges = []payment{{ID: "ch_1", Order: "o-17", Cents: 4000, Status: "paid"}}
	d.p.refunds = []payment{{ID: "re_hand", Of: "ch_1", Cents: 1000}}
	d.p.closed = true
	give := workflow.Define("give", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "refund", Refund{d.p}, RefundInput{Order: "o-17", Charge: "ch_1", Cents: 4000})
	})
	if id, err := workflow.RunInline(t.Context(), give, ""); err == nil || !workflow.IsPermanent(err) {
		t.Fatal("a part passed for the whole:", id, err)
	}
	d.p.blind = errors.New("the list is down")
	if id, err := workflow.RunInline(t.Context(), give, ""); err == nil || workflow.IsPermanent(err) {
		t.Fatal("a refusal nobody could check is no clear no:", id, err)
	}
	d.p.closed, d.p.blind = false, nil
	if _, err := workflow.RunInline(t.Context(), give, ""); err != nil || d.p.left("ch_1") != 0 {
		t.Fatal(err, d.p.refunds)
	}
}

func TestCheck(t *testing.T) {
	for _, down := range []error{nil, noDriver} {
		d := open(t.Context(), io.Discard, "")
		out, err := workflowtest.Check(t, Sell(d.p, &Courier{down}), alice)
		if (err == nil) != (down == nil) || d.p.taken() != 1 || len(d.p.refunds) != map[bool]int{true: 0, false: 1}[down == nil] {
			t.Error(out, err, d.p.taken(), len(d.p.refunds))
		}
	}
}

// recorder is a test that only takes notes.
type recorder struct {
	testing.TB
	failed string
}

func (r *recorder) Helper()                   {}
func (r *recorder) Logf(string, ...any)       {}
func (r *recorder) Errorf(f string, a ...any) { r.failed += fmt.Sprintf(f, a...) }
func (r *recorder) Fatalf(f string, a ...any) { r.failed += fmt.Sprintf(f, a...) }

// Two equal lines are two requests that only their number tells apart. Check
// asks for the line's id in the input.
func TestTwoEqualLines(t *testing.T) {
	d := open(t.Context(), io.Discard, "")
	lines := workflow.Define("lines", func(ctx workflow.Ctx, o Order) (string, error) {
		for range 2 {
			if _, err := workflow.Do(ctx, "charge", Charge{p: d.p}, ChargeInput{Order: o.ID, Card: o.Card, Cents: 1500}); err != nil {
				return "", err
			}
		}
		return "paid", nil
	})
	r := &recorder{TB: t}
	if _, err := workflowtest.Check(r, lines, alice); err != nil || d.p.taken() != 2 || !strings.Contains(r.failed, "charge#1") {
		t.Fatal(err, d.p.taken(), r.failed)
	}
	t.Log(r.failed)
}
