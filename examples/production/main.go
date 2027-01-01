// Command production is a shop on the way from one process to several: it
// opens the engine as a server does, deploys a new version, takes it back, and
// asks what somebody should look at. It is the code of docs/start/production.md.
//
// It runs on a SQLite file with a clock moved by hand. A real shop of this size
// has Postgres, see openPostgres.
package main

//lint:file-ignore U1000 the guide shows openPostgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/undo"
	_ "modernc.org/sqlite" // registers the driver "sqlite"
)

// Packed says that an order is packed.
var Packed = workflow.NewSignal[string]("packed")

// step is one thing the shop does for an order. It prints itself here. In a real
// shop it is a call to somebody else.
type step struct {
	name string
	w    io.Writer
}

func (s step) Name() string { return s.name }

// Keyed implements workflow.Keyed.
func (step) Keyed() bool { return true }

// Run implements workflow.Action.
func (s step) Run(ctx context.Context, order string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New(s.name + ": called outside a flow, so there is no key")
	}
	return s.request(key, order)
}

// request stands for the call to somebody else, who does the work of a key once.
func (s step) request(_, order string) (string, error) {
	fmt.Fprintf(s.w, "%s %s\n", s.name, order)
	return s.name, nil
}

// orderV1 charges, waits until the order is packed, and ships it.
func orderV1(w io.Writer) workflow.Flow[string, string] {
	return workflow.Define("order", func(ctx workflow.Ctx, order string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", step{"charge", w}, order); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", step{"ship", w}, order)
	}, workflow.Accepts(Packed))
}

// orderV2 also mails the buyer at the end.
func orderV2(w io.Writer) workflow.Flow[string, string] {
	return workflow.Define("order", func(ctx workflow.Ctx, order string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", step{"charge", w}, order); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "ship", step{"ship", w}, order); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", step{"mail", w}, order)
	}, workflow.Version(2), workflow.Accepts(Packed))
}

// snippet:postgres
func openPostgres(dsn string, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	db, err := sql.Open("pgx", dsn) // import _ "github.com/jackc/pgx/v5/stdlib"
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(20)
	db.SetConnMaxLifetime(30 * time.Minute)
	return sqlstore.Open(db, pg.Dialect{}, opts...)
}

// snippet:end

func openSQLite(path string, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, err
	}
	return sqlstore.Open(db, sqlite.Dialect{}, opts...)
}

// snippet:engine
// newEngine is the one place where the shop sets its engine up, so that all
// its programs agree. server names the machine in the lists of the admin.
func newEngine(store *sqlstore.Store, server string, log *slog.Logger, more ...engine.Option) *engine.Engine {
	return engine.New(store.Backend(), append([]engine.Option{
		engine.Node(fmt.Sprintf("%s-%d", server, os.Getpid())), // never the same for two processes
		engine.Retention(30 * 24 * time.Hour),                  // delete what was done a month ago
		engine.Logger(log),                                     // the shop's own log
	}, more...)...)
}

// snippet:end

// snippet:web
// order is all the web server knows of the flow: what it starts, and the
// signals it sends. The body is in the worker's program.
var order = workflow.Ref[string, string]("order", workflow.Accepts(Packed))

// openWeb sets up the web server's engine. It fails when workers run and none
// of them accepts a signal of the order.
func openWeb(ctx context.Context, store *sqlstore.Store, server string, log *slog.Logger, more ...engine.Option) (*engine.Engine, error) {
	eng := newEngine(store, server, log, append(more, engine.StartOnly())...)
	return eng, eng.CheckSends(ctx, order)
}

// snippet:end

// snippet:serve
func serve(ctx context.Context, worker *engine.Worker) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()
	select {
	case err := <-ended: // it could not start
		return err
	case <-ctx.Done():
	}
	limit, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	return errors.Join(worker.Drain(limit), <-ended)
}

// snippet:end

// snippet:giveup
// giveUp cancels the failed runs that were started before t and that nobody
// has repaired. t says nothing of when a run failed: leave out a flow that lives for
// months, whose run may have failed only tonight. Retention deletes them later, like every cancelled run. A run that
// cannot be read stops no other: the error names it at the end. It leaves a failed undo
// alone: call undo again for it, for a cancelled one is never made again.
//
// Run it when nobody repairs runs: one that is reset between the last look and the
// cancel is cancelled all the same. A cancel gives no money back: call undo for such a run
// afterwards, before Retention deletes it. It also frees a key without KeepKey, so stop a
// webhook that repeats before the cancel, and start the work anew only after the undo.
func giveUp(ctx context.Context, eng *engine.Engine, t time.Time) (n int, err error) {
	var unread error
	q := backend.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusFailed}, Limit: 200}
	for {
		page, err := eng.Query(ctx, q)
		if damaged := (*backend.DamagedError)(nil); errors.As(err, &damaged) {
			unread = errors.Join(unread, err) // the page has the others
		} else if err != nil {
			return n, err
		}
		for _, r := range page.Runs {
			if !r.Created.Before(t) || r.Flow == undo.FlowName {
				continue
			}
			ref := workflow.RunRef{ID: r.ID}
			now, err := eng.Get(ctx, ref)
			if err == nil && (now.Status != workflow.StatusFailed || now.Attempt != r.Attempt) {
				continue // somebody repairs it, or tried to
			}
			if err == nil {
				err = eng.Cancel(ctx, ref)
			}
			if errors.Is(err, workflow.ErrRunEnded) || errors.Is(err, workflow.ErrNotFound) {
				continue // it ended or was deleted since we read it
			}
			if damaged := (*backend.DamagedError)(nil); errors.As(err, &damaged) {
				unread = errors.Join(unread, err) // a run above or below it cannot be read
				continue
			}
			if err != nil {
				return n, err
			}
			n++
		}
		if page.Next == "" {
			return n, unread
		}
		q.After = page.Next
	}
}

// snippet:end

// snippet:check
// check says what somebody should look at now. Nothing is good news.
func check(ctx context.Context, eng *engine.Engine) (alerts []string, err error) {
	const patience = 5 * time.Minute
	adm := admin.New(eng)
	health, err := adm.Health(ctx) // fails when the database does not answer
	if err != nil {
		return nil, err
	}
	var unread []string
	others := func(err error) error { // a run that cannot be read hides no other
		if damaged := (*backend.DamagedError)(nil); errors.As(err, &damaged) {
			unread = append(unread, damaged.Names...)
			return nil
		}
		return err
	}
	const many = 100
	for _, status := range []workflow.RunStatus{workflow.StatusFailed, workflow.StatusChanged} {
		page, err := eng.Query(ctx, backend.RunQuery{Statuses: []workflow.RunStatus{status}, Limit: many})
		if err = others(err); err != nil {
			return nil, err
		}
		if n := len(page.Runs); n == many {
			alerts = append(alerts, fmt.Sprintf("%d runs or more are %s", many, status))
		} else if n > 0 {
			alerts = append(alerts, fmt.Sprintf("%d run(s) %s", n, status))
		}
	}
	stats, err := adm.Queues(ctx)
	if err = others(err); err != nil {
		return nil, err
	}
	slices.Sort(unread) // both lists may have named it
	if unread = slices.Compact(unread); len(unread) > 0 {
		alerts = append(alerts, fmt.Sprintf("%d run(s) cannot be read: %v", len(unread), unread))
	}
	for _, q := range stats.Queues {
		if late := health.At.Sub(q.OldestDue); !q.OldestDue.IsZero() && !q.Paused && late > patience {
			alerts = append(alerts, fmt.Sprintf("queue %q: the oldest run is %s late", q.Name, late))
		}
	}
	if stats.Truncated { // it reads 10,000 runs, see admin.WithQueueScan
		alerts = append(alerts, fmt.Sprintf("only %d runs were looked at: others may be late", stats.Scanned))
	}
	unserved, err := eng.Unserved(ctx, patience)
	if err != nil {
		return nil, err
	}
	for _, v := range unserved {
		alerts = append(alerts, fmt.Sprintf("%d run(s) of %s version %d: no worker has this version", v.ForWorkers(), v.Flow, v.Pin))
	}
	nodes, err := adm.Nodes(ctx)
	if err == nil && len(nodes) == 0 {
		alerts = append(alerts, "no worker is alive")
	}
	return alerts, err
}

// snippet:end

// monday is when the shop deploys version 1.
var monday = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)

// shop is the file, the clock and the printer of the example.
type shop struct {
	path string
	clk  *clock.Fake
	w    io.Writer
}

// release runs one worker process with flows while fn works.
func (s shop) release(ctx context.Context, server string, fn func(ctx context.Context, eng *engine.Engine) error, flows ...workflow.Definition) (err error) {
	store, err := openSQLite(s.path, sqlstore.WithClock(s.clk))
	if err != nil {
		return err
	}
	defer store.DB().Close()
	// Its log lines go nowhere here: they hold times of the real clock.
	eng := newEngine(store, server, nil, engine.Clock(s.clk))
	worker := eng.Worker()
	if err := worker.Register(flows...); err != nil {
		return err
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	ended := make(chan error, 1)
	go func() { ended <- serve(ctx, worker) }()
	err = fn(ctx, eng)
	stop()
	return errors.Join(err, <-ended)
}

func (s shop) order(ctx context.Context, eng *engine.Engine, fl workflow.Flow[string, string], name string) error {
	if _, err := fl.Start(ctx, eng, name, workflow.Key(name), workflow.KeepKey()); err != nil {
		return err
	}
	return eng.Idle(ctx)
}

func (s shop) packed(ctx context.Context, eng *engine.Engine, name string) error {
	if err := workflow.Send(ctx, eng, workflow.RunRef{Flow: "order", Key: name}, Packed, "maria"); err != nil {
		return err
	}
	return eng.Idle(ctx)
}

func (s shop) look(ctx context.Context, eng *engine.Engine) error {
	alerts, err := check(ctx, eng)
	if err != nil {
		return err
	}
	if len(alerts) == 0 {
		fmt.Fprintln(s.w, "check: nothing to do")
	}
	for _, a := range alerts {
		fmt.Fprintln(s.w, "check:", a)
	}
	return nil
}

func run(ctx context.Context, w io.Writer) error {
	dir, err := os.MkdirTemp("", "production")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	s := shop{path: filepath.Join(dir, "shop.db"), clk: clock.NewFake(monday), w: w}
	store, err := openSQLite(s.path)
	if err != nil {
		return err
	}
	// The step "migrate" of a deploy: before the first new process starts.
	if err := errors.Join(store.Migrate(ctx), store.DB().Close()); err != nil {
		return err
	}
	return s.rollback(ctx)
}

func (s shop) rollback(ctx context.Context) error {
	v1, v2 := orderV1(s.w), orderV2(s.w)
	fmt.Fprintln(s.w, "-- monday, the release with version 1")
	if err := s.release(ctx, "server-a", func(ctx context.Context, eng *engine.Engine) error {
		return s.order(ctx, eng, v1, "order-1")
	}, v1); err != nil {
		return err
	}

	s.clk.Advance(24 * time.Hour)
	fmt.Fprintln(s.w, "-- tuesday, the release with versions 1 and 2")
	if err := s.release(ctx, "server-a", func(ctx context.Context, eng *engine.Engine) error {
		return s.order(ctx, eng, v2, "order-2")
	}, v1, v2); err != nil {
		return err
	}

	fmt.Fprintln(s.w, "-- an hour later, back to the release with version 1")
	s.clk.Advance(time.Hour)
	if err := s.release(ctx, "server-a", func(ctx context.Context, eng *engine.Engine) error {
		if err := errors.Join(s.packed(ctx, eng, "order-1"), s.packed(ctx, eng, "order-2")); err != nil {
			return err
		}
		fmt.Fprintln(s.w, "-- six minutes later")
		s.clk.Advance(6 * time.Minute)
		if err := eng.Idle(ctx); err != nil {
			return err
		}
		return s.look(ctx, eng)
	}, v1); err != nil {
		return err
	}

	fmt.Fprintln(s.w, "-- wednesday, versions 1 and 2 again, repaired")
	s.clk.Advance(24 * time.Hour)
	return s.release(ctx, "server-a", func(ctx context.Context, eng *engine.Engine) error {
		if err := eng.Idle(ctx); err != nil {
			return err
		}
		return s.look(ctx, eng)
	}, v1, v2)
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
