// Command waiting shows how a run waits: for a person, for the first of several
// things, for a signal that may come too late, for time, and for months. It is the code of
// docs/concepts/waiting.md.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/filestore"
)

// snippet:signal
// Decision is what Bob answers.
type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

// Approval carries a Decision into a waiting run.
var Approval = workflow.NewSignal[Decision]("approval")

// snippet:end

// snippet:expense
// Expense is what Alice wants back.
type Expense struct {
	ID    string `json:"id"`
	Who   string `json:"who"`
	Cents int64  `json:"cents"`
}

// Approve asks Bob and gives him two days.
var Approve = workflow.Define("expense.approve", func(ctx workflow.Ctx, e Expense) (string, error) {
	question := fmt.Sprintf("Pay %s %d.%02d for %s?", e.Who, e.Cents/100, e.Cents%100, e.ID)
	if err := workflow.Event(ctx, "asked", question); err != nil {
		return "", err
	}
	d, err := workflow.Wait(ctx, "approval", Approval, workflow.Timeout(48*time.Hour))
	switch {
	case errors.Is(err, workflow.ErrTimeout):
		return "nobody answered in time", nil
	case err != nil:
		return "", err
	case !d.Approved:
		return "refused by " + d.By, nil
	}
	return "approved by " + d.By, nil
}, workflow.Accepts(Approval))

// snippet:end

// snippet:answers
// bob answers what the run asks. A real one would print the question and read a
// line from the terminal.
func bob(w io.Writer) workflow.InlineOption {
	return workflow.Answers(func(_ context.Context, asked workflow.Waiting) ([]byte, error) {
		fmt.Fprintf(w, "bob is asked: %s (signal %s, call %s)\n", asked.Event, asked.Signal, asked.Key)
		return json.Marshal(Decision{Approved: true, By: "bob"})
	})
}

// snippet:end

func runApprove(ctx context.Context, w io.Writer, e Expense) error {
	// snippet:run
	out, err := workflow.RunInline(ctx, Approve, e, bob(w))
	if err != nil {
		return err
	}
	fmt.Fprintln(w, out)
	// snippet:end
	return nil
}

func runLater(ctx context.Context, w io.Writer, e Expense, dir string) error {
	// snippet:later
	saved := []workflow.InlineOption{workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("taxi-7")}

	// Monday: nobody is there to answer, so the run is saved and RunInline returns.
	_, err := workflow.RunInline(ctx, Approve, e, saved...)
	fmt.Fprintln(w, "monday:", err)
	fmt.Fprintln(w, "still waiting:", errors.Is(err, workflow.ErrWaiting))

	// Tuesday, another process: the same run goes on.
	out, err := workflow.RunInline(ctx, Approve, e, append(saved, bob(w))...)
	fmt.Fprintln(w, "tuesday:", out, err)
	// snippet:end
	return err
}

// snippet:timeout
func runTimeout(ctx context.Context, w io.Writer, e Expense) error {
	friday := clock.NewFake(time.Date(2026, 3, 6, 9, 0, 0, 0, time.UTC))
	out, err := workflow.RunInline(ctx, Approve, e, workflow.Clock(friday))
	fmt.Fprintf(w, "%s: %s\n", friday.Now().Format("Mon 15:04"), out)
	return err
}

// snippet:end

// snippet:select
// Paid and Cancelled are the two things that may happen to an open order.
var (
	Paid      = workflow.NewSignal[string]("paid")
	Cancelled = workflow.NewSignal[string]("cancelled")
)

// Hold keeps an order for three days: until it is paid, cancelled or too old.
var Hold = workflow.Define("order.hold", func(ctx workflow.Ctx, order string) (string, error) {
	return workflow.Select(ctx, "ending",
		workflow.On(Paid, func(ctx workflow.Ctx, receipt string) (string, error) {
			return "ship " + order + ", receipt " + receipt, nil
		}),
		workflow.On(Cancelled, func(ctx workflow.Ctx, reason string) (string, error) {
			return "drop " + order + ": " + reason, nil
		}),
		workflow.OnTimeout(72*time.Hour, func(ctx workflow.Ctx) (string, error) { // a payment may come a little late: see "Before you pay back"
			return "drop " + order + ": not paid in three days", nil
		}),
	)
}, workflow.Accepts(Paid, Cancelled))

// snippet:end

func runSelect(ctx context.Context, w io.Writer) error {
	paid := workflow.Answers(func(_ context.Context, asked workflow.Waiting) ([]byte, error) {
		if asked.Signal != Paid.Name() {
			return nil, workflow.ErrWaiting
		}
		return json.Marshal("r-1")
	})
	for _, opt := range []workflow.InlineOption{paid, workflow.Clock(clock.NewFake(time.Date(2026, 3, 6, 9, 0, 0, 0, time.UTC)))} {
		out, err := workflow.RunInline(ctx, Hold, "order-42", opt)
		if err != nil {
			return err
		}
		fmt.Fprintln(w, out)
	}
	return nil
}

// snippet:monthly
// Report asks for the figures of each month, and takes only figures that came
// after it asked. They come within five days or not at all.
var Report = workflow.Define("figures.quarter", func(ctx workflow.Ctx, months []string) (string, error) {
	got := ""
	for _, m := range months {
		n, err := workflow.Wait(ctx, "figures", Figures, workflow.SinceReached(), workflow.Timeout(5*24*time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			got += m + ": missing. "
			continue
		}
		if err != nil {
			return "", err
		}
		got += fmt.Sprintf("%s: %d. ", m, n)
	}
	return got, nil
}, workflow.Accepts(Figures))

// Figures are one month's sales.
var Figures = workflow.NewSignal[int]("figures")

// snippet:end

// snippet:last-look
// Shipped comes from the warehouse, with the number of the parcel.
var Shipped = workflow.NewSignal[string]("shipped")

// Deliver charges, gives the warehouse two days, and pays the money back when
// nothing was shipped.
func Deliver(charge, refund workflow.Action[string, string]) workflow.Flow[string, string] {
	return workflow.Define("order.deliver", func(ctx workflow.Ctx, order string) (string, error) {
		payment, err := workflow.Do(ctx, "charge", charge, order)
		if err != nil {
			return "", err
		}
		charged, _ := workflow.LastCall(ctx)

		parcel, err := workflow.Wait(ctx, "shipped", Shipped, workflow.Timeout(48*time.Hour))
		if errors.Is(err, workflow.ErrTimeout) { // it may have come after the deadline: look once more
			parcel, err = workflow.Wait(ctx, "last-look", Shipped, workflow.Timeout(-1))
		}
		switch {
		case errors.Is(err, workflow.ErrTimeout):
			_, err = workflow.Do(workflow.Compensating(ctx, charged), "refund", refund, payment,
				workflow.Retry(workflow.RetryPolicy{Attempts: 10, Initial: time.Second, Max: 5 * time.Minute}))
			return "not shipped, paid back", err
		case err != nil:
			return "", err
		}
		return "shipped as " + parcel, nil
	}, workflow.Accepts(Shipped))
}

// snippet:end

// provider stands for the two requests to a payment provider, which knows a
// request by its key.
type provider struct{ name string }

func (p provider) Name() string { return p.name }
func (provider) Keyed() bool    { return true }
func (p provider) Run(ctx context.Context, of string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New(p.name + ": called outside a flow, so there is no key")
	}
	return p.request(key, of)
}

// request stands for the request.
func (p provider) request(_, of string) (string, error) { return p.name + " " + of, nil }

func runDeliver(ctx context.Context, w io.Writer) error {
	friday := clock.NewFake(time.Date(2026, 3, 6, 9, 0, 0, 0, time.UTC))
	out, err := workflow.RunInline(ctx, Deliver(provider{"card.charge"}, provider{"card.refund"}), "order-42", workflow.Clock(friday))
	fmt.Fprintf(w, "%s: %s\n", friday.Now().Format("Mon 15:04"), out)
	return err
}

// snippet:forgot
// Forgot waits for a signal it does not accept.
var Forgot = workflow.Define("expense.forgot", func(ctx workflow.Ctx, _ string) (string, error) {
	d, err := workflow.Wait(ctx, "approval", Approval)
	return d.By, err
})

// snippet:end

// snippet:subscription
// Plan is all the next generation needs to know about the months before.
type Plan struct {
	Customer string `json:"customer"`
	Month    int    `json:"month"`
}

// Stop ends a subscription.
var Stop = workflow.NewSignal[string]("stop")

// Subscription charges once a month until the customer stops it. After every
// twelve months it goes on as a new generation.
func Subscription(charge workflow.Action[Plan, string]) workflow.Flow[Plan, string] {
	self := workflow.Ref[Plan, string]("subscription")
	return workflow.Define("subscription", func(ctx workflow.Ctx, p Plan) (string, error) {
		for range 12 {
			reason, err := workflow.Wait(ctx, "stop", Stop, workflow.Timeout(30*24*time.Hour))
			if err == nil {
				return fmt.Sprintf("stopped after %d months: %s (generation %d)", p.Month, reason, workflow.Info(ctx).Generation), nil
			}
			if !errors.Is(err, workflow.ErrTimeout) {
				return "", err
			}
			p.Month++
			if _, err := workflow.Do(ctx, "charge", charge, p); err != nil {
				return "", err
			}
		}
		return "", self.ContinueAsNew(ctx, p)
	}, workflow.Accepts(Stop))
}

// snippet:end

// chargeCard stands for a payment provider.
type chargeCard struct{ made *int }

func (chargeCard) Name() string { return "card.charge" }
func (chargeCard) Keyed() bool  { return true }
func (c chargeCard) Run(ctx context.Context, p Plan) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("card.charge: called outside a flow, so there is no key")
	}
	return c.request(key, p)
}

// request stands for the request, whose key a real provider remembers.
func (c chargeCard) request(_ string, p Plan) (string, error) {
	*c.made++
	return fmt.Sprintf("ch_%d", p.Month), nil
}

func runSubscription(ctx context.Context, w io.Writer) error {
	made := 0
	enough := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
		if made < 26 {
			return nil, workflow.ErrWaiting
		}
		return json.Marshal("moving abroad")
	})
	from := workflow.Clock(clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)))
	out, err := workflow.RunInline(ctx, Subscription(chargeCard{&made}), Plan{Customer: "acme"}, enough, from)
	fmt.Fprintln(w, out)
	return err
}

// snippet:sleep
// Remind writes to a new customer a week after they joined.
var Remind = workflow.Define("customer.remind", func(ctx workflow.Ctx, name string) (string, error) {
	if err := workflow.Sleep(ctx, "first-week", 7*24*time.Hour); err != nil {
		return "", err
	}
	return "how is it going, " + name + "?", nil
})

// snippet:end

func runSleep(ctx context.Context, w io.Writer) error {
	// snippet:sleep-run
	monday := clock.NewFake(time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC))
	out, err := workflow.RunInline(ctx, Remind, "maria", workflow.Clock(monday))
	fmt.Fprintf(w, "%s: %s\n", monday.Now().Format(time.DateOnly), out)
	// snippet:end
	return err
}

// snippet:until
// Contract ends on a date.
type Contract struct {
	Customer string    `json:"customer"`
	Ends     time.Time `json:"ends"`
}

// Renewed says that a customer signed again.
var Renewed = workflow.NewSignal[string]("renewed")

// Renewal reminds a customer three days before the contract ends, and waits
// for the signature until the end. now is time.Now, or a test's clock.
func Renewal(now func() time.Time) workflow.Flow[Contract, string] {
	// left is the time until a date. It asks the clock in a saved call, so every
	// later pass gets the same answer.
	left := func(ctx workflow.Ctx, id string, date time.Time) (time.Duration, error) {
		t, err := workflow.Run(ctx, id, func(context.Context) (time.Time, error) { return now(), nil }, workflow.ReadOnly())
		return max(date.Sub(t), time.Millisecond), err // never 0: Timeout(0) waits for ever
	}
	return workflow.Define("contract.renewal", func(ctx workflow.Ctx, c Contract) (string, error) {
		d, err := left(ctx, "now", c.Ends.AddDate(0, 0, -3))
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "until-reminder", d); err != nil {
			return "", err
		}
		if err := workflow.Event(ctx, "reminded", c.Customer+", your contract ends soon"); err != nil {
			return "", err
		}
		if d, err = left(ctx, "now-again", c.Ends); err != nil {
			return "", err
		}
		by, err := workflow.Wait(ctx, "renewed", Renewed, workflow.Timeout(d))
		if errors.Is(err, workflow.ErrTimeout) {
			return "ended", nil
		}
		return "renewed by " + by, err
	}, workflow.Accepts(Renewed))
}

// snippet:end

func runUntil(ctx context.Context, w io.Writer) error {
	// snippet:until-run
	clk := clock.NewFake(time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC))
	c := Contract{Customer: "acme", Ends: time.Date(2026, 3, 31, 0, 0, 0, 0, time.UTC)}
	out, err := workflow.RunInline(ctx, Renewal(clk.Now), c, workflow.Clock(clk))
	fmt.Fprintf(w, "%s: %s\n", clk.Now().Format("2006-01-02 15:04"), out)
	// snippet:end
	return err
}

func run(ctx context.Context, w io.Writer) error {
	dir, err := os.MkdirTemp("", "waiting")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	taxi := Expense{ID: "taxi-7", Who: "alice", Cents: 4250}
	if err := runApprove(ctx, w, taxi); err != nil {
		return err
	}
	if err := runLater(ctx, w, taxi, dir); err != nil {
		return err
	}
	if err := runTimeout(ctx, w, taxi); err != nil {
		return err
	}
	if err := runSelect(ctx, w); err != nil {
		return err
	}
	if err := runDeliver(ctx, w); err != nil {
		return err
	}
	if err := errors.Join(runSleep(ctx, w), runUntil(ctx, w)); err != nil {
		return err
	}
	_, err = workflow.RunInline(ctx, Forgot, "")
	fmt.Fprintln(w, err)
	return runSubscription(ctx, w)
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
