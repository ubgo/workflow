// Command first-flow is the program of docs/start/first-flow.md: an expense
// report that waits for a manager and is then paid.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
)

type Report struct {
	ID      string `json:"id"`
	Who     string `json:"who"`
	Manager string `json:"manager"`
	Euros   int    `json:"euros"`
}

// out is where the services write what they do; a test reads it.
var out io.Writer = os.Stdout

// snippet:action
type Payment struct {
	Report string `json:"report"`
	To     string `json:"to"`
	Euros  int    `json:"euros"`
}

// Pay sends money to a person.
type Pay struct{}

func (Pay) Name() string { return "bank.pay" }
func (Pay) Keyed() bool  { return true } // Run sends its CallKey

func (Pay) Run(ctx context.Context, p Payment) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("bank.pay: called outside a flow, so there is no key")
	}
	err := request(key, "bank: paid %d EUR to %s\n", p.Euros, p.To)
	return "tx_" + p.Report, err
}

// snippet:end

// request stands for a request to the bank or the mail server. A real one
// remembers the key, and does nothing at a second request with it.
func request(_, format string, args ...any) error {
	_, err := fmt.Fprintf(out, format, args...)
	return err
}

// Mail sends a mail.
type Mail struct{}

type Letter struct {
	To   string `json:"to"`
	Text string `json:"text"`
}

func (Mail) Name() string { return "mail.send" }
func (Mail) Keyed() bool  { return true }

func (Mail) Run(ctx context.Context, l Letter) (bool, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return false, errors.New("mail.send: called outside a flow, so there is no key")
	}
	return true, request(key, "mail to %s: %s\n", l.To, l.Text)
}

// snippet:signal
type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

var Approval = workflow.NewSignal[Decision]("approval")

// snippet:end

// snippet:flow
var Expense = workflow.Define("expense", func(ctx workflow.Ctx, r Report) (string, error) {
	if err := tell(ctx, r.Manager, fmt.Sprintf("please approve %d EUR for %s", r.Euros, r.Who)); err != nil {
		return "", err
	}
	d, err := workflow.Wait(ctx, "approval", Approval, workflow.Timeout(48*time.Hour))
	if errors.Is(err, workflow.ErrTimeout) {
		return "nobody answered", nil
	}
	if err != nil {
		return "", err
	}
	if !d.Approved {
		return "refused by " + d.By, nil
	}
	return workflow.Do(ctx, "pay", Pay{}, Payment{Report: r.ID, To: r.Who, Euros: r.Euros})
}, workflow.Accepts(Approval))

// snippet:end

// snippet:helpers
// tell makes a saved call, so it asks for a workflow.Ctx.
func tell(ctx workflow.Ctx, who, text string) error {
	logLine(ctx, "telling "+who) // a workflow.Ctx is a context.Context
	_, err := workflow.Do(ctx, "tell", Mail{}, Letter{To: who, Text: text})
	return err
}

// logLine is ordinary code. It knows nothing about flows.
func logLine(ctx context.Context, text string) {
	if ctx.Err() == nil {
		fmt.Fprintln(out, "log:", text)
	}
}

// snippet:end

func run(ctx context.Context, w io.Writer) error {
	out = w
	dir, err := os.MkdirTemp("", "first-flow")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	// snippet:run
	report := Report{ID: "7", Who: "bob", Manager: "maria", Euros: 240}
	store := workflow.Store(filestore.Dir(dir))

	result, err := workflow.RunInline(ctx, Expense, report, store, workflow.RunIDOf("expense-7"))
	fmt.Fprintf(w, "monday: result %q, error: %v\n", result, err)
	// snippet:end
	if !errors.Is(err, workflow.ErrWaiting) {
		return fmt.Errorf("the run should wait: %w", err)
	}

	// snippet:answer
	yes := workflow.Answers(func(ctx context.Context, asked workflow.Waiting) ([]byte, error) {
		return []byte(`{"approved": true, "by": "maria"}`), nil
	})
	result, err = workflow.RunInline(ctx, Expense, report, store, workflow.RunIDOf("expense-7"), yes)
	fmt.Fprintf(w, "tuesday: result %q, error: %v\n", result, err)
	// snippet:end
	return err
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
