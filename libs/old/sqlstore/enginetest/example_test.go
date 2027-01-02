package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	_ "modernc.org/sqlite" // registers the driver "sqlite"
)

// The examples of package sqlstore that run. They stand here because that module
// has no database driver.

// openInMemory opens a store on a database that is gone when the program ends. It
// has one connection, since each connection to ":memory:" is a database of its own.
// An app gives a file: "shop.db?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)".
func openInMemory(ctx context.Context) *sqlstore.Store {
	db, err := sql.Open("sqlite", ":memory:")
	must(err)
	db.SetMaxOpenConns(1)
	store, err := sqlstore.Open(db, sqlite.Dialect{})
	must(err)
	must(store.Migrate(ctx))
	return store
}

// workOn runs flows on a worker of eng until stop is called.
func workOn(ctx context.Context, eng *engine.Engine, flows ...workflow.Definition) (stop func()) {
	worker := eng.Worker()
	must(worker.Register(flows...))
	ctx, cancel := context.WithCancel(ctx)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		_ = worker.Start(ctx) // it answers why it stopped: cancel
	}()
	return func() { cancel(); <-ended }
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// A store, an engine on it, a worker, and one run.
func Example() {
	ctx := context.Background()
	greet := workflow.Define("greet", func(ctx workflow.Ctx, name string) (string, error) {
		return "hello " + name, nil
	})

	store := openInMemory(ctx)
	defer store.DB().Close()
	eng := engine.New(store.Backend())
	defer workOn(ctx, eng, greet)()

	run, err := greet.Start(ctx, eng, "Ada")
	must(err)
	out, err := run.Result(ctx)
	fmt.Println(out, err)
	// Output: hello Ada <nil>
}

// A run that is started in the app's own transaction exists when the transaction
// commits, and never when it rolls back.
func Example_transaction() {
	ctx := context.Background()
	ship := workflow.Define("ship", func(ctx workflow.Ctx, order int) (string, error) {
		return fmt.Sprintf("order %d is on its way", order), nil
	})

	store := openInMemory(ctx)
	db := store.DB()
	defer db.Close()
	_, err := db.ExecContext(ctx, "CREATE TABLE orders (id INTEGER PRIMARY KEY)")
	must(err)
	eng := engine.New(store.Backend())

	// save writes the order and starts its run, both or neither.
	save := func(order int, commit bool) workflow.Handle[string] {
		tx, err := db.BeginTx(ctx, nil)
		must(err)
		defer tx.Rollback() // does nothing after the commit
		_, err = tx.ExecContext(ctx, "INSERT INTO orders (id) VALUES (?)", order)
		must(err)
		run, err := ship.Start(ctx, eng.Tx(tx), order)
		must(err)
		if commit {
			must(tx.Commit())
			eng.Wake()
		}
		return ship.Attach(eng, run.Ref())
	}
	first, second := save(1, false), save(2, true)

	defer workOn(ctx, eng, ship)()
	_, err = first.Info(ctx)
	fmt.Println("order 1 was never written:", errors.Is(err, workflow.ErrNotFound))
	out, err := second.Result(ctx)
	fmt.Println(out, err)
	// Output:
	// order 1 was never written: true
	// order 2 is on its way <nil>
}

// Two engines share the runs of one database, as the web server and the worker of
// an app do. The one that only starts runs needs no worker.
func Example_twoProcesses() {
	ctx := context.Background()
	double := workflow.Define("double", func(ctx workflow.Ctx, n int) (int, error) { return 2 * n, nil })

	store := openInMemory(ctx)
	defer store.DB().Close()
	web := engine.New(store.Backend(), engine.StartOnly())
	run, err := double.Start(ctx, web, 21, workflow.Key("answer"))
	must(err)
	info, err := run.Info(ctx)
	must(err)
	fmt.Println("before the worker:", info.Status)

	defer workOn(ctx, engine.New(store.Backend()), double)()
	out, err := run.Result(ctx)
	fmt.Println(out, err)
	// Output:
	// before the worker: queued
	// 42 <nil>
}

// RunInline keeps a run in a store without an engine: a script that stops half way
// is called again with the same id, and the calls it finished are not made again.
func Example_withoutAnEngine() {
	ctx := context.Background()
	offline := true
	report := workflow.Define("report", func(ctx workflow.Ctx, day string) (string, error) {
		rows, err := workflow.Run(ctx, "count", func(context.Context) (int, error) {
			fmt.Println("counting the rows of", day)
			return 7, nil
		})
		if err != nil {
			return "", err
		}
		return workflow.Run(ctx, "mail", func(context.Context) (string, error) {
			if offline {
				return "", errors.New("the mail server is down")
			}
			return fmt.Sprintf("mailed %d rows", rows), nil
		})
	})

	store := openInMemory(ctx)
	defer store.DB().Close()
	kept := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("report-monday")}
	_, err := workflow.RunInline(ctx, report, "monday", kept...)
	fmt.Println("failed:", err != nil)

	offline = false
	out, err := workflow.RunInline(ctx, report, "monday", append(kept, workflow.ResetFrom("mail#0"))...)
	fmt.Println(out, err)
	// Output:
	// counting the rows of monday
	// failed: true
	// mailed 7 rows <nil>
}

// Two table prefixes in one database are two stores that know nothing of each other, here
// one that keeps its runs for ten years and one for a month. One transaction starts a run in
// each, both or neither. A name that cannot be a part of a table's is refused.
func Example_tablePrefix() {
	ctx := context.Background()
	ship := workflow.Define("ship", func(workflow.Ctx, int) (string, error) { return "shipped", nil })
	report := workflow.Define("report", func(workflow.Ctx, int) (string, error) { return "reported", nil })

	store := openInMemory(ctx)
	db := store.DB()
	defer db.Close()
	reports, err := sqlstore.Open(db, sqlite.Dialect{}, sqlstore.WithTablePrefix("reports_"))
	must(err)
	must(reports.Migrate(ctx))
	const day = 24 * time.Hour
	long := engine.New(store.Backend(), engine.Retention(3650*day))
	short := engine.New(reports.Backend(), engine.Retention(30*day))

	start := func(order int, commit bool) (workflow.Handle[string], workflow.Handle[string]) {
		tx, err := db.BeginTx(ctx, nil)
		must(err)
		defer tx.Rollback() // does nothing after the commit
		a, err := ship.Start(ctx, long.Tx(tx), order)
		must(err)
		b, err := report.Start(ctx, short.Tx(tx), order)
		must(err)
		if commit {
			must(tx.Commit())
			long.Wake()
			short.Wake()
		}
		return ship.Attach(long, a.Ref()), report.Attach(short, b.Ref())
	}
	noShip, noReport := start(1, false)
	shipped, reported := start(2, true)

	defer workOn(ctx, long, ship)()
	defer workOn(ctx, short, report)()
	_, err1 := noShip.Info(ctx)
	_, err2 := noReport.Info(ctx)
	fmt.Println("none of order 1:", errors.Is(err1, workflow.ErrNotFound), errors.Is(err2, workflow.ErrNotFound))
	a, err := shipped.Result(ctx)
	must(err)
	b, err := reported.Result(ctx)
	must(err)
	fmt.Println("order 2:", a, "and", b)

	_, err = sqlstore.Open(db, sqlite.Dialect{}, sqlstore.WithTablePrefix("Reports-"))
	fmt.Println(errors.Is(err, sqlstore.ErrInvalid))
	// Output:
	// none of order 1: true true
	// order 2: shipped and reported
	// true
}
