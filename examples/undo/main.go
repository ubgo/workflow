// Command undo takes back a booking that was made by mistake, after its run is
// done. It is the code of docs/libraries/undo.md.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/undo"
	_ "modernc.org/sqlite" // registers the driver "sqlite"
)

// Trip is what Alice booked.
type Trip struct {
	ID    string `json:"id"`
	Euros int    `json:"euros"`
}

var out io.Writer = os.Stdout

// snippet:action
// Card charges a card, and can give the money back.
type Card struct{}

func (Card) Name() string { return "card.charge" }
func (Card) Keyed() bool  { return true } // the bank gets workflow.CallKey

// Run implements workflow.Action. It returns the bank's receipt.
func (Card) Run(ctx context.Context, t Trip) (string, error) {
	fmt.Fprintf(out, "bank: took %d EUR\n", t.Euros)
	return "receipt-" + t.ID, nil
}

// CanUndo and Undo make it an undo.Undoer.
func (Card) CanUndo() bool { return true }

func (Card) Undo(ctx context.Context, t Trip, receipt string) error {
	// A real one sends workflow.CallKey(ctx) along: an undo may run twice.
	fmt.Fprintf(out, "bank: gave back %d EUR of %s\n", t.Euros, receipt)
	return nil
}

// snippet:end

// Seat books a seat, and can free it.
type Seat struct{}

func (Seat) Name() string { return "seat.book" }
func (Seat) Keyed() bool  { return true }

// Run implements workflow.Action.
func (Seat) Run(ctx context.Context, t Trip) (string, error) {
	fmt.Fprintln(out, "airline: booked seat 12A")
	return "12A", nil
}

// CanUndo implements undo.Undoer.
func (Seat) CanUndo() bool { return true }

// Undo implements undo.Undoer.
func (Seat) Undo(ctx context.Context, t Trip, seat string) error {
	fmt.Fprintln(out, "airline: freed seat", seat)
	return nil
}

// Mail writes a letter. Nothing takes a letter back.
type Mail struct{}

func (Mail) Name() string { return "mail.send" }

// Run implements workflow.Action.
func (Mail) Run(ctx context.Context, t Trip) (string, error) {
	fmt.Fprintln(out, "mail: have a good trip")
	return "sent", nil
}

var book = workflow.Define("trip.book", func(ctx workflow.Ctx, t Trip) (string, error) {
	if _, err := workflow.Do(ctx, "charge", Card{}, t); err != nil {
		return "", err
	}
	seat, err := workflow.Do(ctx, "seat", Seat{}, t)
	if err != nil {
		return "", err
	}
	_, err = workflow.Do(ctx, "mail", Mail{}, t)
	return seat, err
})

func open(ctx context.Context, path string) (*sqlstore.Store, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, err
	}
	store, err := sqlstore.Open(db, sqlite.Dialect{})
	if err != nil {
		return nil, err
	}
	return store, store.Migrate(ctx)
}

// booked runs the booking on a worker, to its end.
func booked(ctx context.Context, store *sqlstore.Store) (workflow.RunID, error) {
	eng := engine.New(store.Backend())
	worker := eng.Worker()
	if err := worker.Register(book); err != nil {
		return "", err
	}
	ctx, stop := context.WithCancelCause(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); stop(worker.Start(ctx)) }()
	defer func() { stop(nil); <-ended }()
	run, err := book.Start(ctx, eng, Trip{ID: "7", Euros: 120})
	if err != nil {
		return "", err
	}
	_, err = run.Result(ctx)
	return run.Ref().ID, err
}

func run(ctx context.Context, w io.Writer) error {
	out = w
	dir, err := os.MkdirTemp("", "undo")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	store, err := open(ctx, filepath.Join(dir, "trips.db"))
	if err != nil {
		return err
	}
	defer store.DB().Close()
	id, err := booked(ctx, store)
	if err != nil {
		return err
	}
	fmt.Fprintln(w, "-- it was the wrong day")
	// snippet:actions
	charge, _ := undo.Undoable(Card{})
	seat, _ := undo.Undoable(Seat{})
	actions := []undo.Action{charge, seat}
	// snippet:end
	// snippet:refused
	_, err = undo.Run(ctx, store, id, actions)
	var open *undo.NotCoveredError
	if errors.As(err, &open) {
		fmt.Fprintln(w, "nothing undone, not covered:", open.Keys)
	}
	// snippet:end
	// snippet:plan
	plan, err := undo.Plan(ctx, store, id, actions, undo.Skip("mail#0"))
	if err != nil {
		return err
	}
	for _, e := range plan.Effects {
		fmt.Fprintln(w, "would undo", e.Key, "of", e.Action)
	}
	// snippet:end
	for range 2 {
		// snippet:run
		done, err := undo.Run(ctx, store, id, actions, undo.Skip("mail#0"))
		if err != nil {
			return err
		}
		fmt.Fprintln(w, "undone:", done.Undone)
		// snippet:end
	}
	return nil
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
