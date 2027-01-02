// Command errors-and-retries is the code of the guide
// docs/concepts/errors-and-retries.md: a retried call, a definite no, errors a
// flow recognises after they were saved, and a plain job that retries whole.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Payment is what a customer pays.
type Payment struct {
	Order string `json:"order"`
	Cents int64  `json:"cents"`
}

// Charge is an action whose provider gives the scripted answers in turn, and
// then a charge id.
type Charge struct {
	w       io.Writer
	clk     clock.Clock
	start   time.Time
	answers *[]error
}

// Name implements workflow.Action.
func (Charge) Name() string { return "payments.charge" }

// Keyed implements workflow.Keyed.
func (Charge) Keyed() bool { return true }

// Run implements workflow.Action.
func (c Charge) Run(ctx context.Context, p Payment) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.charge: called outside a flow, so there is no key")
	}
	return c.request(key, p)
}

// request stands for the request to the provider, which takes the money once
// for each key.
func (c Charge) request(_ string, _ Payment) (string, error) {
	at := c.clk.Now().Sub(c.start)
	if len(*c.answers) > 0 {
		err := (*c.answers)[0]
		*c.answers = (*c.answers)[1:]
		fmt.Fprintf(c.w, "  +%v: %v\n", at, err)
		return "", err
	}
	fmt.Fprintf(c.w, "  +%v: charged\n", at)
	return "ch_1", nil
}

// snippet:sentinel
var ErrDeclined = errors.New("card declined")

// LimitError says how much a card still allows.
type LimitError struct {
	Left int64 `json:"left"`
}

func (e *LimitError) Error() string { return fmt.Sprintf("only %d cents left on the card", e.Left) }

// snippet:end

// snippet:two
// noReply is the error of a provider whose answer never came.
type noReply struct{ err error }

func (e noReply) Error() string   { return "no reply: " + e.err.Error() }
func (e noReply) Permanent() bool { return false }

// neitherPaid is what an action returns when one provider said nothing and the other one no.
func neitherPaid(lost error) error {
	return errors.Join(noReply{lost}, workflow.Permanent(ErrDeclined))
}

// snippet:end

// table is the host's error codes.
func table() (*workflow.ErrorCodes, error) {
	// snippet:codes
	codes := workflow.NewErrorCodes()
	if err := codes.Register("payments/declined", ErrDeclined); err != nil {
		return nil, err
	}
	if err := workflow.RegisterErrorType[*LimitError](codes, "payments/limit"); err != nil {
		return nil, err
	}
	// snippet:end
	return codes, nil
}

func pay(charge Charge) workflow.Flow[Payment, string] {
	// snippet:retry
	policy := workflow.RetryPolicy{Attempts: 5, Initial: time.Second, Max: time.Minute}
	return workflow.Define("pay", func(ctx workflow.Ctx, p Payment) (string, error) {
		return workflow.Do(ctx, "charge", charge, p, workflow.Retry(policy))
	})
	// snippet:end
}

// checkout decides what to do with a final failure.
func checkout(charge Charge) workflow.Flow[Payment, string] {
	return workflow.Define("checkout", func(ctx workflow.Ctx, p Payment) (string, error) {
		// snippet:decide
		id, err := workflow.Do(ctx, "charge", charge, p, workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Second}))
		var limit *LimitError
		var call *workflow.CallError
		switch {
		case workflow.IsPermanent(err) && errors.Is(err, ErrDeclined): // refused, and no try before took the money
			return "ask for another card", nil
		case workflow.IsPermanent(err) && errors.As(err, &limit):
			return fmt.Sprintf("offer to pay %d cents now", limit.Left), nil
		case errors.As(err, &call):
			return "", fmt.Errorf("order %s: %d tries: %w", p.Order, call.Attempts, err)
		}
		// snippet:end
		return id, err
	})
}

// report is a plain job: no saved call, so it retries as a whole.
func report(w io.Writer) workflow.Flow[string, string] {
	tries := 0
	// snippet:job
	return workflow.Define("report", func(ctx workflow.Ctx, month string) (string, error) {
		tries++
		fmt.Fprintln(w, "  build the report, try", tries)
		if tries < 3 {
			return "", errors.New("the database is busy")
		}
		return "report for " + month, nil
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3, Initial: time.Minute}))
	// snippet:end
}

func run(ctx context.Context, w io.Writer) error {
	codes, err := table()
	if err != nil {
		return err
	}
	start := time.Date(2026, 5, 4, 9, 0, 0, 0, time.UTC)
	// Every run has a clock that jumps over the backoff, and a script of answers.
	try := func(title string, flow func(Charge) workflow.Flow[Payment, string], answers ...error) {
		fmt.Fprintln(w, title)
		clk := clock.NewFake(start)
		out, err := workflow.RunInline(ctx, flow(Charge{w, clk, start, &answers}), Payment{Order: "o-7", Cents: 2500}, workflow.Clock(clk), workflow.WithErrors(codes))
		var failed *workflow.RunError
		if errors.As(err, &failed) {
			// snippet:runerror
			fmt.Fprintln(w, "  run:", failed.Status, "resumable:", failed.Resumable)
			fmt.Fprintf(w, "  call: %q code: %q\n", failed.Call, failed.Code)
			// snippet:end
		}
		fmt.Fprintln(w, "  result:", out, err)
	}
	busy := errors.New("provider busy")

	try("two failed tries:", pay, busy, busy)
	// snippet:answers
	later := workflow.RetryAfter(30*time.Second, errors.New("429 too many requests"))
	closed := workflow.Snooze(2 * time.Hour)
	declined := workflow.Permanent(fmt.Errorf("bank: %w", ErrDeclined))
	limited := workflow.Permanent(&LimitError{Left: 900})
	// snippet:end
	try("the provider says when:", pay, later, closed)
	try("a definite no:", checkout, declined)
	try("a definite no with a value:", checkout, limited)
	try("the policy is used up:", checkout, busy, busy, busy, busy, busy)

	fmt.Fprintln(w, "the caller decides:")
	clk, p, answers := clock.NewFake(start), Payment{Order: "o-8", Cents: 2500}, []error{declined}
	payFlow := pay(Charge{w, clk, start, &answers})
	// snippet:caller
	id, err := workflow.RunInline(ctx, payFlow, p, workflow.WithErrors(codes), workflow.Clock(clk))
	var ended *workflow.RunError
	switch {
	case workflow.IsPermanent(err) && errors.Is(err, ErrDeclined):
		fmt.Fprintln(w, "  tell bob: use another card")
	case errors.As(err, &ended):
		fmt.Fprintln(w, "  tell the operator:", ended.Call, "failed")
	case err == nil:
		fmt.Fprintln(w, "  paid:", id)
	}
	// snippet:end
	if ended == nil && errors.As(err, &ended) {
		fmt.Fprintln(w, "  codes:", ended.Code)
	}

	fmt.Fprintln(w, "a plain job:")
	out, err := workflow.RunInline(ctx, report(w), "may", workflow.Clock(clock.NewFake(start)))
	fmt.Fprintln(w, "  result:", out, err)
	return keyServiceAway(ctx, w)
}
