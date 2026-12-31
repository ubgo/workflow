// Command quickstart is the program of docs/start/quickstart.md: a checkout as
// a plain job, as a flow with two saved calls, and as a run kept in files that
// goes on after the program was killed.
//
//	go run ./examples/quickstart                 all three steps
//	go run ./examples/quickstart -crash files    die while the courier books
//	go run ./examples/quickstart files           go on from there
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
)

// snippet:types
type Order struct {
	ID    string `json:"id"`
	Cents int    `json:"cents"`
}

type Shipment struct {
	Charge string `json:"charge"`
	Label  string `json:"label"`
}

// snippet:end

// out is where the two services write what they do; a test reads it.
var out io.Writer = os.Stdout

var crash = flag.Bool("crash", false, "die while the courier books")

// request stands for a request to a provider. A real provider remembers the key,
// and does nothing at a second request with it.
func request(_, format string, args ...any) error {
	_, err := fmt.Fprintf(out, format, args...)
	return err
}

// snippet:charge
// Charge takes the money of an order.
type Charge struct{}

func (Charge) Name() string { return "payments.charge" }
func (Charge) Keyed() bool  { return true } // Run sends its CallKey

func (Charge) Run(ctx context.Context, o Order) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.charge: called outside a flow, so there is no key")
	}
	err := request(key, "payments: charged %d cents for order %s\n", o.Cents, o.ID)
	return "ch_" + o.ID, err
}

// snippet:end

// snippet:book
// Book orders a courier.
type Book struct{}

func (Book) Name() string { return "courier.book" }
func (Book) Keyed() bool  { return true }

func (Book) Run(ctx context.Context, o Order) (string, error) {
	if *crash {
		fmt.Fprintln(out, "courier: the power goes out")
		os.Exit(1)
	}
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("courier.book: called outside a flow, so there is no key")
	}
	err := request(key, "courier: booked for order %s\n", o.ID)
	return "label_" + o.ID, err
}

// snippet:end

// snippet:job
var CheckoutJob = workflow.Define("checkout-job", func(ctx workflow.Ctx, o Order) (Shipment, error) {
	charge, err := Charge{}.Run(ctx, o)
	if err != nil {
		return Shipment{}, err
	}
	label, err := Book{}.Run(ctx, o)
	return Shipment{Charge: charge, Label: label}, err
})

// snippet:end

// snippet:flow
var Checkout = workflow.Define("checkout", func(ctx workflow.Ctx, o Order) (Shipment, error) {
	charge, err := workflow.Do(ctx, "charge", Charge{}, o)
	if err != nil {
		return Shipment{}, err
	}
	label, err := workflow.Do(ctx, "book", Book{}, o)
	return Shipment{Charge: charge, Label: label}, err
})

// snippet:end

func runJob(ctx context.Context, w io.Writer) error {
	// snippet:run-job
	shipment, err := workflow.RunInline(ctx, CheckoutJob, Order{ID: "42", Cents: 1900})
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "shipped: %+v\n", shipment)
	// snippet:end
	return nil
}

func runFlow(ctx context.Context, w io.Writer) error {
	// snippet:run-flow
	shipment, err := workflow.RunInline(ctx, Checkout, Order{ID: "42", Cents: 1900})
	// snippet:end
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "shipped: %+v\n", shipment)
	return nil
}

func runFiles(ctx context.Context, w io.Writer) error {
	// snippet:run-files
	store := filestore.Dir(filepath.Join(os.TempDir(), "quickstart-runs"))
	shipment, err := workflow.RunInline(ctx, Checkout, Order{ID: "42", Cents: 1900},
		workflow.Store(store),
		workflow.RunIDOf("order-42"))
	// snippet:end
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "shipped: %+v\n", shipment)
	return nil
}

func run(ctx context.Context, w io.Writer) error {
	out = w
	for _, step := range []func(context.Context, io.Writer) error{runJob, runFlow, runFiles} {
		if err := step(ctx, w); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	flag.Parse()
	step := run
	if flag.Arg(0) == "files" {
		step = runFiles
	}
	if err := step(context.Background(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
