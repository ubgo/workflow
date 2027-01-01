// Command recovery takes an order that failed half way and brings it to its
// end. It is the code of docs/concepts/recovery.md and docs/concepts/giving-back.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"regexp"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
)

// Order is what Alice bought.
type Order struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

// service stands for a company on the internet: a bank, a courier. Like a real
// payment provider it gives a key it knows its first answer again.
type service[In any] struct {
	w       io.Writer
	name    string
	down    error             // what it answers instead of working
	did     int               // how often it really worked
	answers map[string]string // by key; nil: it takes no keys, as a mail server
}

func (s *service[In]) Name() string { return s.name }
func (s *service[In]) Keyed() bool  { return s.answers != nil }

// Run implements workflow.Action.
func (s *service[In]) Run(ctx context.Context, _ In) (string, error) {
	key, ok := "none", true
	if s.Keyed() {
		key, ok = workflow.CallKey(ctx)
	}
	if !ok {
		return "", errors.New(s.name + ": called outside a flow, so there is no key")
	}
	if a, ok := s.answers[key]; ok {
		fmt.Fprintf(s.w, "  %s: key %s again, the answer is still %s\n", s.name, short(key), a)
		return a, nil
	}
	if s.down != nil {
		fmt.Fprintf(s.w, "  %s: key %s, NO: %v\n", s.name, short(key), s.down)
		return "", s.down
	}
	s.did++
	a := fmt.Sprintf("%s-%d", s.name, s.did)
	if s.Keyed() {
		s.answers[key] = a
	}
	fmt.Fprintf(s.w, "  %s: key %s, done: %s\n", s.name, short(key), a)
	return a, nil
}

var longHash = regexp.MustCompile("^.*/|(~h.{4})[0-9a-f]*")

// short is a key for the eye: without the run's own id in front, and with four
// digits of its hash.
func short(key string) string { return longHash.ReplaceAllString(key, "$1") }

func open(w io.Writer, name string) *service[Order] { return openFor[Order](w, name) }

func openFor[In any](w io.Writer, name string) *service[In] {
	return &service[In]{w: w, name: name, answers: map[string]string{}}
}

// snippet:order
// PlaceOrder takes the money, writes a mail and books the courier.
func PlaceOrder(charge, mail, courier workflow.Action[Order, string]) workflow.Flow[Order, string] {
	return workflow.Define("order.place", func(ctx workflow.Ctx, o Order) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", mail, o); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "courier", courier, o)
	})
}

// snippet:end

func runOrder(ctx context.Context, w io.Writer, dir string) error {
	charge, mail, courier := open(w, "charge"), open(w, "mail"), open(w, "courier")
	mail.answers = nil
	order := Order{ID: "42", Cents: 5000}
	// snippet:story
	place := PlaceOrder(charge, mail, courier)
	try := func(what string, opts ...workflow.InlineOption) {
		fmt.Fprintln(w, what)
		opts = append(opts, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("order-42"))
		out, err := workflow.RunInline(ctx, place, order, opts...)
		if err != nil {
			out = err.Error()
		}
		fmt.Fprintln(w, "  =>", out)
	}
	courier.down = errors.New("no driver today")
	try("friday")
	courier.down = nil
	try("monday, run it again")
	try("monday, reset from the courier", workflow.ResetFrom("courier#0"))
	// snippet:end
	// snippet:start
	try("reset from the start", workflow.ResetFrom("~start"))
	// snippet:end
	return nil
}

func runDeclined(ctx context.Context, w io.Writer, dir string) error {
	charge, mail, courier := open(w, "charge"), open(w, "mail"), open(w, "courier")
	mail.answers = nil
	place := PlaceOrder(charge, mail, courier)
	opts := []workflow.InlineOption{workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("order-43")}
	order := Order{ID: "43", Cents: 5000}
	// snippet:declined
	charge.down = workflow.Permanent(errors.New("card declined"))
	_, err := workflow.RunInline(ctx, place, order, opts...)
	fmt.Fprintln(w, "  =>", err)

	charge.down = nil // Alice's bank raised her limit
	out, err := workflow.RunInline(ctx, place, order, append(opts, workflow.ResetFrom("charge#0"))...)
	fmt.Fprintln(w, "  =>", out)
	// snippet:end
	return err
}

func runJob(ctx context.Context, w io.Writer, dir string) error {
	// snippet:job
	tries := 0
	report := workflow.Define("report", func(ctx workflow.Ctx, day string) (string, error) {
		if tries++; tries == 1 {
			return "", errors.New("the disk is full")
		}
		return "report of " + day, nil
	})
	saved := []workflow.InlineOption{workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("report-1")}
	_, err := workflow.RunInline(ctx, report, "monday", saved...)
	fmt.Fprintln(w, err)
	_, err = workflow.RunInline(ctx, report, "monday", saved...)
	fmt.Fprintln(w, err)
	out, err := workflow.RunInline(ctx, report, "monday", append(saved, workflow.ResetFrom("~body"))...)
	fmt.Fprintln(w, out)
	// snippet:end
	return err
}

// snippet:saga
// Refund says which charge goes back, by its receipt: an order may have more than one.
type Refund struct {
	Charge string `json:"charge"`
	Cents  int64  `json:"cents"`
}

// PlaceOrUndo gives the money back when no courier comes.
func PlaceOrUndo(charge, courier workflow.Action[Order, string], refund workflow.Action[Refund, string]) workflow.Flow[Order, string] {
	return workflow.Define("order.undo", func(ctx workflow.Ctx, o Order) (string, error) {
		var undo []func() error // newest last

		receipt, err := workflow.Do(ctx, "charge", charge, o)
		if err != nil {
			return "", err // nothing to undo yet
		}
		charged, _ := workflow.LastCall(ctx)
		undo = append(undo, func() error {
			_, err := workflow.Do(workflow.Compensating(ctx, charged), "refund", refund, Refund{receipt, o.Cents})
			return err
		})

		label, err := workflow.Do(ctx, "courier", courier, o)
		if err != nil { // a real flow asks workflow.IsPermanent first: the courier may have been booked
			for i := len(undo) - 1; i >= 0; i-- {
				err = errors.Join(err, undo[i]())
			}
			return "", err
		}
		return label, nil
	})
}

// snippet:end

func runSaga(ctx context.Context, w io.Writer, dir string) error {
	order := Order{ID: "44", Cents: 5000}
	for _, refundErr := range []error{nil, errors.New("the connection broke")} {
		charge, courier, refund := open(w, "charge"), open(w, "courier"), openFor[Refund](w, "refund")
		place := PlaceOrUndo(charge, courier, refund)
		try := func(what string, id workflow.RunID, opts ...workflow.InlineOption) {
			fmt.Fprintln(w, what)
			out, err := workflow.RunInline(ctx, place, order, append(opts, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf(id))...)
			if err != nil {
				out = strings.ReplaceAll(err.Error(), "\n", ", and ")
			}
			fmt.Fprintln(w, "  =>", out)
		}
		courier.down, refund.down = errors.New("no driver today"), refundErr
		try("friday", "order-44")
		courier.down, refund.down = nil, nil
		try("monday, reset from the courier", "order-44", workflow.ResetFrom("courier#0"))
		if refundErr != nil {
			try("reset from the refund", "order-44", workflow.ResetFrom("refund#0"))
		}
		try("a new run", "order-44-again")
		if err := os.RemoveAll(dir); err != nil {
			return err
		}
	}
	return nil
}

func run(ctx context.Context, w io.Writer) error {
	dir, err := os.MkdirTemp("", "recovery")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	return errors.Join(
		runOrder(ctx, w, dir+"/order"),
		runDeclined(ctx, w, dir+"/declined"),
		runJob(ctx, w, dir+"/job"),
		runSaga(ctx, w, dir+"/saga"),
		runBranches(ctx, w),
	)
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
