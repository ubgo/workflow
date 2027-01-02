// Command workers runs one flow on workers: in memory, on a SQLite file,
// across a restart and past a killed process, with schedules and limits. It is
// the code of docs/start/workers.md.
package main

//lint:file-ignore U1000 the guide shows openPostgres and appWrite

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	_ "modernc.org/sqlite" // registers the driver "sqlite"
)

// Order is what Bob bought.
type Order struct {
	ID    string `json:"id"`
	Buyer string `json:"buyer"`
	Euros int    `json:"euros"`
}

// Bank stands for a payment provider. It lives outside the program, and it
// knows a key it has seen: then it takes no money again.
type Bank struct {
	mu   sync.Mutex
	w    io.Writer
	keys map[string]bool
	hang func(key string) // called once the money is taken, before the answer
}

func (b *Bank) Name() string { return "bank.charge" }

// Keyed implements workflow.Keyed: Run sends its CallKey.
func (b *Bank) Keyed() bool { return true }

// Run implements workflow.Action.
func (b *Bank) Run(ctx context.Context, o Order) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("bank.charge: called outside a flow, so there is no key")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.keys[key] {
		fmt.Fprintf(b.w, "bank: order %s, a key I know, nothing taken\n", o.ID)
		return "tx-" + o.ID, nil
	}
	b.keys[key] = true
	fmt.Fprintf(b.w, "bank: took %d EUR for order %s\n", o.Euros, o.ID)
	if b.hang != nil {
		b.hang(key)
	}
	return "tx-" + o.ID, nil
}

// Mail sends a letter.
type Mail struct{ w io.Writer }

func (Mail) Name() string { return "mail.send" }
func (Mail) Keyed() bool  { return true }

// Run implements workflow.Action.
func (m Mail) Run(ctx context.Context, text string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("mail.send: called outside a flow, so there is no key")
	}
	return m.post(key, text)
}

// post stands for the request to the mail server, which sends one letter for
// each key.
func (m Mail) post(_, text string) (string, error) {
	fmt.Fprintln(m.w, "mail:", text)
	return "sent", nil
}

// The services of the shop. run sets where they write.
var (
	bank = &Bank{w: os.Stdout, keys: map[string]bool{}}
	mail = &Mail{w: os.Stdout}
)

// snippet:flow
var Packed = workflow.NewSignal[string]("packed")

var Fulfil = workflow.Define("order.fulfil", func(ctx workflow.Ctx, o Order) (string, error) {
	if _, err := workflow.Do(ctx, "charge", bank, o); err != nil {
		return "", err
	}
	who, err := workflow.Wait(ctx, "packed", Packed)
	if err != nil {
		return "", err
	}
	return workflow.Do(ctx, "mail", mail, o.Buyer+", your lamp was packed by "+who)
}, workflow.Accepts(Packed), workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Second}))

// snippet:end

// snippet:shop
func shop(ctx context.Context, w io.Writer, be backend.Backend) error {
	eng := engine.New(be)
	worker := eng.Worker()
	if err := worker.Register(Fulfil); err != nil {
		return err
	}
	ctx, stop := context.WithCancelCause(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); stop(worker.Start(ctx)) }()
	defer func() { stop(nil); <-ended }()

	run, err := Fulfil.Start(ctx, eng, Order{ID: "42", Buyer: "bob", Euros: 40}, workflow.Key("order-42"))
	if err != nil {
		return err
	}
	if err := workflow.Send(ctx, eng, run.Ref(), Packed, "maria"); err != nil {
		return err
	}
	result, err := run.Result(ctx)
	fmt.Fprintf(w, "result: %q, error: %v\n", result, err)
	return err
}

// snippet:end

func onMemory(ctx context.Context, w io.Writer) error {
	// snippet:memory
	return shop(ctx, w, memory.New())
	// snippet:end
}

// snippet:sqlite
func openSQLite(path string, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, err
	}
	return sqlstore.Open(db, sqlite.Dialect{}, opts...)
}

// snippet:end

// snippet:app-write
// appWrite runs fn in a transaction of the app's own, and all of it again when the
// SQLite file was busy for the whole busy_timeout.
func appWrite(ctx context.Context, db *sql.DB, fn func(tx *sql.Tx) error) error {
	once := func() error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback() // after a commit it does nothing
		if err := fn(tx); err != nil {
			return err
		}
		return tx.Commit()
	}
	for try := 1; ; try++ {
		err := once()
		var sqliteErr interface{ Code() int }
		busy := errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == 5 // SQLITE_BUSY
		if !busy || try == 5 {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(try) * 50 * time.Millisecond):
		}
	}
}

// snippet:end

func onSQLite(ctx context.Context, w io.Writer, path string) error {
	// snippet:on-sqlite
	store, err := openSQLite(path)
	if err != nil {
		return err
	}
	defer store.DB().Close()
	if err := store.Migrate(ctx); err != nil {
		return err
	}
	return shop(ctx, w, store.Backend())
	// snippet:end
}

// snippet:status
// status is what a page says about one order.
func status(ctx context.Context, eng *engine.Engine, id workflow.RunID) (string, error) {
	run := Fulfil.Attach(eng, workflow.RunRef{ID: id})
	info, err := run.Info(ctx)
	if err != nil {
		return "", err // workflow.ErrNotFound for an id nobody knows
	}
	if !info.Status.Stopped() { // queued, running or waiting
		return string(info.Status), nil
	}
	result, err := run.Result(ctx) // returns at once: the run has stopped
	if err != nil {
		return string(info.Status), nil // err is for your log, and not for the buyer
	}
	return string(info.Status) + ", " + result, nil
}

// snippet:end

// snippet:postgres
func openPostgres(dsn string, opts ...sqlstore.Option) (*sqlstore.Store, error) {
	db, err := sql.Open("pgx", dsn) // import _ "github.com/jackc/pgx/v5/stdlib"
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(20)
	return sqlstore.Open(db, pg.Dialect{}, opts...)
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

// monday is when the shop of the examples opens.
var monday = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)

// process does what one process of the shop does: it opens the file, runs a
// worker while fn works, and stops cleanly. Its time is clk.
func process(ctx context.Context, path string, clk clock.Clock, fn func(ctx context.Context, eng *engine.Engine) error) (err error) {
	store, err := openSQLite(path, sqlstore.WithClock(clk))
	if err != nil {
		return err
	}
	defer store.DB().Close()
	if err := store.Migrate(ctx); err != nil {
		return err
	}
	eng := engine.New(store.Backend(), engine.Clock(clk))
	worker := eng.Worker()
	if err := worker.Register(Fulfil); err != nil {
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

func restart(ctx context.Context, w io.Writer, path string) error {
	clk := clock.NewFake(monday)
	var ref workflow.RunRef
	err := process(ctx, path, clk, func(ctx context.Context, eng *engine.Engine) error {
		run, err := Fulfil.Start(ctx, eng, Order{ID: "43", Buyer: "bob", Euros: 40}, workflow.Key("order-43"))
		if err != nil {
			return err
		}
		ref = run.Ref()
		return eng.Idle(ctx)
	})
	if err != nil {
		return err
	}

	fmt.Fprintln(w, "-- monday evening, no worker runs")
	store, err := openSQLite(path)
	if err != nil {
		return err
	}
	defer store.DB().Close()
	// snippet:web
	web := engine.New(store.Backend(), engine.StartOnly())
	run := Fulfil.Attach(web, ref)
	info, err := run.Info(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "order 43 is %s for %s\n", info.Status, info.WaitingFor)
	if err := workflow.Send(ctx, web, run.Ref(), Packed, "maria"); err != nil {
		return err
	}
	// snippet:end
	page, err := status(ctx, web, ref.ID)
	if err != nil {
		return err
	}
	fmt.Fprintln(w, "the page says:", page)

	fmt.Fprintln(w, "-- tuesday, another process")
	clk.Advance(24 * time.Hour)
	return process(ctx, path, clk, func(ctx context.Context, eng *engine.Engine) error {
		result, err := Fulfil.Attach(eng, ref).Result(ctx)
		fmt.Fprintf(w, "result: %q, error: %v\n", result, err)
		page, perr := status(ctx, eng, ref.ID)
		fmt.Fprintln(w, "the page says:", page)
		return errors.Join(err, perr)
	})
}

// dieEnv holds the file of the shop in a process that is started to be killed.
const dieEnv = "WORKERS_EXAMPLE_DIES_ON"

// die is that process: its worker charges order 44, and the bank's answer
// never comes.
func die(path string) error {
	bank.hang = func(key string) {
		fmt.Println("key:", key)
		select {} // killed here
	}
	return process(context.Background(), path, clock.NewFake(monday), func(ctx context.Context, eng *engine.Engine) error {
		if _, err := Fulfil.Start(ctx, eng, Order{ID: "44", Buyer: "bob", Euros: 40}, workflow.Key("order-44")); err != nil {
			return err
		}
		return eng.Idle(ctx)
	})
}

// killed starts such a process, waits for its charge and kills it with
// SIGKILL. The bank outlives it: here it learns the key.
func killed(ctx context.Context, w io.Writer, path string) error {
	program, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, program)
	cmd.Env = append(os.Environ(), dieEnv+"="+path)
	cmd.Stderr = os.Stderr
	lines, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	in := bufio.NewScanner(lines)
	for in.Scan() {
		if key, ok := strings.CutPrefix(in.Text(), "key: "); ok {
			bank.keys[key] = true
			break
		}
		fmt.Fprintln(w, in.Text())
	}
	_ = cmd.Process.Kill()
	if err := cmd.Wait(); cmd.ProcessState == nil || cmd.ProcessState.Exited() {
		return fmt.Errorf("the process ended by itself: %w", err)
	}
	return in.Err()
}

func takeover(ctx context.Context, w io.Writer, path string) error {
	fmt.Fprintln(w, "-- 09:00:00, a worker charges order 44 and is killed")
	if err := killed(ctx, w, path); err != nil {
		return err
	}
	clk := clock.NewFake(monday)
	return process(ctx, path, clk, func(ctx context.Context, eng *engine.Engine) error {
		for _, wait := range []time.Duration{29 * time.Second, 2 * time.Second} {
			fmt.Fprintf(w, "-- %s, another worker looks\n", clk.Now().Add(wait).Format(time.TimeOnly))
			clk.Advance(wait) // last: the worker writes to w from here on
			if err := eng.Idle(ctx); err != nil {
				return err
			}
			info, err := eng.Info(ctx, workflow.RunRef{Flow: Fulfil.Name(), Key: "order-44"})
			if err != nil {
				return err
			}
			fmt.Fprintln(w, "order 44 is", info.Status)
		}
		return nil
	})
}

func starts(ctx context.Context, w io.Writer) error {
	clk := clock.NewFake(monday)
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk))
	now := clk.Now()
	// snippet:starts
	order := Order{ID: "45", Buyer: "alice", Euros: 90}
	first, err := Fulfil.Start(ctx, eng, order, workflow.Key("order-45"), workflow.KeepKey(), workflow.At(now.Add(time.Hour)))
	if err != nil {
		return err
	}
	again, err := Fulfil.Start(ctx, eng, order, workflow.Key("order-45"), workflow.KeepKey())
	fmt.Fprintln(w, "exists:", errors.Is(err, workflow.ErrExists), "the same run:", again.Ref() == first.Ref())

	order.Euros = 95
	_, err = Fulfil.Start(ctx, eng, order, workflow.Key("order-45"), workflow.KeepKey())
	fmt.Fprintln(w, "conflict:", errors.Is(err, workflow.ErrKeyConflict))

	byKey := workflow.RunRef{Flow: Fulfil.Name(), Key: "order-45"}
	err = workflow.Send(ctx, eng, byKey, Packed, "maria", workflow.DeliveryID("scan-7"))
	// snippet:end
	return err
}

// snippet:report
var berlin = zone("Europe/Berlin")

func zone(name string) *time.Location {
	loc, err := cron.LoadZone(name)
	if err != nil {
		panic(err)
	}
	return loc
}

var Report = workflow.Define("report", func(ctx workflow.Ctx, shop string) (string, error) {
	day := workflow.Info(ctx).Tick.In(berlin).Format(time.DateOnly)
	return workflow.Do(ctx, "mail", mail, "the report of "+shop+" for "+day)
})

// snippet:end

func schedules(ctx context.Context, w io.Writer) error {
	clk := clock.NewFake(monday)
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk))
	worker := eng.Worker()
	// snippet:schedule
	nightly := workflow.Schedule(Report, "nightly", cron.Spec{Expr: "30 0 * * *", Loc: berlin}, "acme", workflow.Revision(1))
	if err := errors.Join(worker.Register(Report), worker.Schedule(nightly)); err != nil {
		return err
	}
	// snippet:end
	return working(ctx, worker, func(ctx context.Context) error {
		for _, days := range []int{1, 3} {
			if err := eng.Idle(ctx); err != nil {
				return err
			}
			next := time.Duration(days) * 24 * time.Hour
			fmt.Fprintf(w, "-- %s, %d day(s) after the last look\n", clk.Now().Add(next).Weekday(), days)
			clk.Advance(next) // last: the worker writes to w from here on
		}
		return eng.Idle(ctx)
	})
}

// working runs fn while the worker runs.
func working(ctx context.Context, worker *engine.Worker, fn func(ctx context.Context) error) error {
	ctx, stop := context.WithCancelCause(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); stop(worker.Start(ctx)) }()
	defer func() { stop(nil); <-ended }()
	return fn(ctx)
}

// Photo is one picture of a shop.
type Photo struct {
	Shop string `json:"shop"`
	File string `json:"file"`
}

// snippet:limit
var Resize = workflow.Define("photo.resize", func(ctx workflow.Ctx, p Photo) (string, error) {
	return workflow.Do(ctx, "resize", scaler, p)
}, workflow.Queue("photos")).LimitBy(2, func(p Photo) string { return "resize:" + p.Shop })

// snippet:end

// Scaler makes a picture small. It counts how many of a shop it has at once.
type Scaler struct {
	mu        sync.Mutex
	now, most map[string]int
}

var scaler = &Scaler{now: map[string]int{}, most: map[string]int{}}

func (s *Scaler) Name() string { return "photo.scale" }

func (s *Scaler) add(shop string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now[shop] += n
	s.most[shop] = max(s.most[shop], s.now[shop])
}

// Run implements workflow.Action.
func (s *Scaler) Run(ctx context.Context, p Photo) (string, error) {
	s.add(p.Shop, 1)
	defer s.add(p.Shop, -1)
	time.Sleep(5 * time.Millisecond)
	return "small-" + p.File, nil
}

func limits(ctx context.Context, w io.Writer) error {
	eng := engine.New(memory.New())
	// snippet:queues
	photos := eng.Worker(engine.Queues("photos"), engine.Slots(4)) // 4 passes at once; the default is 10
	if err := photos.Register(Resize); err != nil {
		return err
	}
	// snippet:end
	return working(ctx, photos, func(ctx context.Context) error {
		var runs []workflow.Handle[string]
		for i := range 12 {
			run, err := Resize.Start(ctx, eng, Photo{Shop: "acme", File: fmt.Sprintf("%d.png", i)})
			if err != nil {
				return err
			}
			runs = append(runs, run)
		}
		for _, run := range runs {
			if _, err := run.Result(ctx); err != nil {
				return err
			}
		}
		fmt.Fprintf(w, "12 photos of acme, at most %d at once\n", scaler.most["acme"])
		return nil
	})
}

func run(ctx context.Context, w io.Writer) error {
	dir, err := os.MkdirTemp("", "workers")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	bank.w, mail.w = w, w
	for _, part := range []struct {
		name string
		do   func() error
	}{
		{"memory", func() error { return onMemory(ctx, w) }},
		{"sqlite", func() error { return onSQLite(ctx, w, filepath.Join(dir, "shop.db")) }},
		{"restart", func() error { return restart(ctx, w, filepath.Join(dir, "restart.db")) }},
		{"takeover", func() error { return takeover(ctx, w, filepath.Join(dir, "takeover.db")) }},
		{"starts", func() error { return starts(ctx, w) }},
		{"schedules", func() error { return schedules(ctx, w) }},
		{"limits", func() error { return limits(ctx, w) }},
	} {
		fmt.Fprintf(w, "== %s\n", part.name)
		if err := part.do(); err != nil {
			return fmt.Errorf("%s: %w", part.name, err)
		}
	}
	return nil
}

func main() {
	var err error
	if path := os.Getenv(dieEnv); path != "" {
		err = die(path)
	} else {
		err = run(context.Background(), os.Stdout)
	}
	if err != nil {
		log.Fatal(err)
	}
}
