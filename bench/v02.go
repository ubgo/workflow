//go:build v02

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/pgnotify"
)

// This file is the other program of this folder, the same scenarios on the
// last v0.2 release: `go build -modfile=v02.mod -tags v02`. The two
// versions have the same import path, so one program cannot hold both.
//
// A v0.2 job is a workflow of one step, as its guides say to write one.

// systemNote follows a system's name in its rows.
const systemNote = ", v0.2.8"

// scenarios are the ones an application that upgrades asks about. They have
// no head: their rows go under this tree's own.
var scenarios = map[string]scenario{
	"insert": {run: v02Insert},
	"e2e":    {run: v02E2E},
	"limits": {run: v02Limits},
	"wake":   {run: v02Wake},
}

const (
	v02Pool  = 16          // connections, as sqlstore and River get
	v02Poll  = time.Second // v0.2's default
	v02Event = "wake"
)

// v02DB is one database of a run, and the clients on it.
type v02DB struct {
	pg      *pgServer
	name    string
	pools   []*sql.DB
	clients []*sqlstore.Client
	woken   countedWakes
}

// countedWakes counts the notifications heard.
type countedWakes struct {
	mu sync.Mutex
	n  int
}

func (c *countedWakes) load() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

type v02Listener struct {
	*pgnotify.Notifier
	c *countedWakes
}

func (l v02Listener) Listen(ctx context.Context, channel string, wake func()) error {
	return l.Notifier.Listen(ctx, channel, func() {
		l.c.mu.Lock()
		l.c.n++
		l.c.mu.Unlock()
		wake()
	})
}

func openV02(ctx context.Context, p params, pgs *pgServer) (*v02DB, error) {
	if p.system != "postgres" || p.backlog > 0 {
		return nil, errors.New("v0.2 is measured on Postgres, without a backlog")
	}
	name, err := pgs.create(ctx, "v02")
	if err != nil {
		return nil, err
	}
	return &v02DB{pg: pgs, name: name}, nil
}

// client opens a client with a pool of its own, as a process of its own has.
func (d *v02DB) client(pool int, notify bool, opts ...sqlstore.Option) (*sqlstore.Client, error) {
	dsn, err := d.pg.dsn(d.name)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, errors.New("open the database failed")
	}
	db.SetMaxOpenConns(pool)
	db.SetMaxIdleConns(pool)
	d.pools = append(d.pools, db)
	if notify {
		opts = append(opts, sqlstore.WithNotifier(v02Listener{pgnotify.New(db), &d.woken}))
	}
	return sqlstore.New(db, sqlb.PostgresDialect{}, append(opts, sqlstore.WithTablePrefix("bench_"))...)
}

// run migrates, registers and starts c; close stops it.
func (d *v02DB) run(ctx context.Context, c *sqlstore.Client, wf workflow.Workflow) error {
	if err := c.Migrate(ctx); err != nil {
		return err
	}
	if err := c.Register(wf); err != nil {
		return err
	}
	if err := c.Start(ctx); err != nil {
		return err
	}
	d.clients = append(d.clients, c)
	return nil
}

func (d *v02DB) close(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, c := range d.clients {
		wg.Go(c.Stop)
	}
	wg.Wait()
	var err error
	for _, db := range d.pools {
		err = errors.Join(err, db.Close())
	}
	return errors.Join(err, d.pg.drop(ctx, d.name))
}

func v02Job(name string, body func(context.Context, msg) error) workflow.Workflow {
	return workflow.Workflow{Name: name, Steps: []workflow.Step{{Name: "run", Run: func(ctx context.Context, in []byte) ([]byte, error) {
		var m msg
		if err := json.Unmarshal(in, &m); err != nil {
			return nil, err
		}
		return nil, body(ctx, m)
	}}}}
}

func v02Enqueue(c *sqlstore.Client, name string) enqueueFunc {
	return func(ctx context.Context, m msg) error {
		b, err := json.Marshal(m)
		if err != nil {
			return err
		}
		_, err = c.Enqueue(ctx, workflow.Job{Workflow: name, Payload: b})
		return err
	}
}

func v02Insert(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	d, err := openV02(ctx, p, pgs)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, closeIf(ctx, d)) }()
	c, err := d.client(v02Pool, false, sqlstore.WithEnqueueOnly())
	if err != nil {
		return res, err
	}
	if err := d.run(ctx, c, v02Job("bench-job", func(context.Context, msg) error { return nil })); err != nil {
		return res, err
	}
	return p.measureInsert(ctx, v02Enqueue(c, "bench-job"))
}

func v02E2E(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	d, err := openV02(ctx, p, pgs)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, closeIf(ctx, d)) }()
	rec := newRecorder(p.jobs)
	c, err := d.client(v02Pool, false, sqlstore.WithWorkers(p.conc))
	if err != nil {
		return res, err
	}
	if err := d.run(ctx, c, v02Job("bench-job", func(_ context.Context, m msg) error { rec.handle(m); return nil })); err != nil {
		return res, err
	}
	return p.measureE2E(ctx, pgs, v02Enqueue(c, "bench-job"), rec, 0, func() (string, error) { return "0", nil })
}

func v02Limits(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	d, err := openV02(ctx, p, pgs)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, closeIf(ctx, d)) }()
	rec := newRecorder(p.runs)
	job := newCapped(p, rec)
	wf := v02Job("bench-capped", job.run)
	wf.Concurrency = &workflow.Concurrency{Key: workflow.KeyFunc(func(workflow.Job) string { return "bench:shared" }), MaxRuns: p.limit}
	for range p.workers {
		c, err := d.client(p.pool, true, sqlstore.WithWorkers(p.conc))
		if err != nil {
			return res, err
		}
		if err := d.run(ctx, c, wf); err != nil {
			return res, err
		}
	}
	return p.measureLimits(ctx, v02Enqueue(d.clients[0], "bench-capped"), rec, job)
}

// v02Wake: the workflow waits for an event of its own run, then a step takes
// it. The time ends at the start of that step's body: v0.2 tells no one of a
// pass's start.
func v02Wake(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	d, err := openV02(ctx, p, pgs)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, closeIf(ctx, d)) }()
	seen := newWakes(p.parked)
	wf := workflow.Workflow{Name: "bench-wake", Steps: []workflow.Step{
		{Name: "wait", Wait: &workflow.WaitSpec{Event: v02Event, OwnRun: true}},
		{Name: "took", After: []string{"wait"}, Run: func(ctx context.Context, in []byte) ([]byte, error) {
			info, _ := workflow.StepInfoFrom(ctx)
			seen.begins(info.RunID.String())
			var sent int64
			if err := json.Unmarshal(in, &sent); err != nil {
				return nil, err
			}
			seen.signalled(info.RunID.String(), sent)
			return nil, nil
		}},
	}}
	c, err := d.client(v02Pool, p.wake == wakeNotify, sqlstore.WithWorkers(p.conc))
	if err != nil {
		return res, err
	}
	if err := d.run(ctx, c, wf); err != nil {
		return res, err
	}
	var (
		mu  sync.Mutex
		ids []string
	)
	start := func(ctx context.Context, m msg) error {
		ref, err := c.Enqueue(ctx, workflow.Job{Workflow: "bench-wake", Payload: []byte(strconv.Itoa(m.N))})
		if err != nil {
			return err
		}
		mu.Lock()
		ids = append(ids, ref.RunID.String())
		mu.Unlock()
		return nil
	}
	if _, err := enqueueAll(ctx, start, p.parked, p.producers, p.payload, kindWarm); err != nil {
		return res, fmt.Errorf("parked runs: %w", err)
	}
	for deadline := time.Now().Add(p.timeout); ; time.Sleep(200 * time.Millisecond) {
		n := 0
		if err := d.pools[0].QueryRowContext(ctx, "SELECT count(*) FROM bench_steps WHERE status = 'waiting'").Scan(&n); err != nil {
			return res, err
		}
		if n >= p.parked {
			break
		}
		if time.Now().After(deadline) {
			return res, fmt.Errorf("%d of %d runs parked within %s", n, p.parked, p.timeout)
		}
	}
	before, l0 := d.woken.load(), loadAverage()
	if err := p.sendFromAnother(ctx, d.name, "", ids); err != nil {
		return res, err
	}
	return p.measureWakes(ctx, seen, l0, v02Poll, func() bool { return d.woken.load() > before })
}

// sendMain is the sending process.
func sendMain(ctx context.Context, args []string, ids io.Reader) (err error) {
	fs := flag.NewFlagSet("bench sender", flag.ContinueOnError)
	fs.String("system", "", "")
	fs.String("dir", "", "")
	name := fs.String("db", "", "")
	pgEnv := fs.String("pg-env", "", "")
	how := fs.String("wake", "", "")
	gap := fs.Duration("send-gap", 0, "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	d := &v02DB{pg: &pgServer{admin: os.Getenv(*pgEnv)}, name: *name}
	c, err := d.client(v02Pool, *how == wakeNotify, sqlstore.WithEnqueueOnly())
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, d.pools[0].Close()) }() // the database is the parent's to drop
	if err := d.pools[0].PingContext(ctx); err != nil {
		return err
	}
	return sendEach(ctx, ids, *gap, func(ctx context.Context, id string, sent int64) error {
		return workflow.SignalRun(ctx, c, workflow.RunRef{RunID: workflow.RunID(id)}, v02Event, strconv.AppendInt(nil, sent, 10))
	})
}
