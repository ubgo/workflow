// Command testing is the program of docs/start/testing.md: a trial that ends
// after two weeks, and a flow with a mistake that workflowtest.Check finds. The
// tests the page shows are in main_test.go.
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

type Signup struct {
	ID    string `json:"id"`
	Email string `json:"email"`
}

type Letter struct {
	To       string `json:"to"`
	Template string `json:"template"`
}

type Bill struct {
	Signup string `json:"signup"`
	Cents  int    `json:"cents"`
}

// snippet:service
// Service is an action whose work is a function, so a test brings its own.
type Service[In any] struct {
	name string
	do   func(ctx context.Context, key string, in In) (string, error)
}

func (s Service[In]) Name() string { return s.name }

// Run gives do the key to send to its provider.
func (s Service[In]) Run(ctx context.Context, in In) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New(s.name + ": called outside a flow, so there is no key")
	}
	return s.do(ctx, key, in)
}

// Keyed says that do sends the key.
func (s Service[In]) Keyed() bool { return true }

// snippet:end

// snippet:flow
var ErrDeclined = errors.New("payments: the card was declined")

// Codes is how a flow recognises ErrDeclined after it was saved.
var Codes = workflow.NewErrorCodes().MustRegister("payments/declined", ErrDeclined)

var Cancel = workflow.NewSignal[string]("cancel")

func Trial(mail Service[Letter], charge Service[Bill]) workflow.Flow[Signup, string] {
	return workflow.Define("trial", func(ctx workflow.Ctx, s Signup) (string, error) {
		if _, err := workflow.Do(ctx, "mail", mail, Letter{s.Email, "welcome"}); err != nil {
			return "", err
		}
		_, err := workflow.Wait(ctx, "cancel", Cancel, workflow.Timeout(14*24*time.Hour))
		if err == nil {
			return "cancelled", nil
		}
		if !errors.Is(err, workflow.ErrTimeout) {
			return "", err
		}
		_, err = workflow.Do(ctx, "charge", charge, Bill{s.ID, 900})
		if workflow.IsPermanent(err) && errors.Is(err, ErrDeclined) {
			_, err := workflow.Do(ctx, "mail", mail, Letter{s.Email, "card-declined"})
			return "declined", err
		}
		return "active", err
	}, workflow.Accepts(Cancel))
}

// snippet:end

// snippet:mistake
// Remind writes to everybody. The order of a map changes from one pass to the
// next, and the order of the calls with it.
func Remind(mail Service[Letter]) workflow.Flow[string, int] {
	return workflow.Define("remind", func(ctx workflow.Ctx, day string) (int, error) {
		customers := map[string]string{
			"alice": "alice@example.com",
			"bob":   "bob@example.com",
			"maria": "maria@example.com",
		}
		for _, email := range customers {
			if _, err := workflow.Do(ctx, "mail", mail, Letter{email, "reminder"}); err != nil {
				return 0, err
			}
		}
		return len(customers), nil
	})
}

// snippet:end

func run(ctx context.Context, w io.Writer) error {
	mail := Service[Letter]{"mail.send", func(_ context.Context, _ string, l Letter) (string, error) {
		fmt.Fprintf(w, "mail to %s: %s\n", l.To, l.Template)
		return "sent", nil
	}}
	charge := Service[Bill]{"payments.charge", func(_ context.Context, _ string, b Bill) (string, error) {
		fmt.Fprintf(w, "charge %d cents for signup %s\n", b.Cents, b.Signup)
		return "ch_" + b.Signup, nil
	}}
	fake := clock.NewFake(time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC))
	state, err := workflow.RunInline(ctx, Trial(mail, charge), Signup{"7", "alice@example.com"}, workflow.Clock(fake), workflow.WithErrors(Codes))
	fmt.Fprintf(w, "%s: %s\n", fake.Now().Format("2 January"), state)
	return err
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
