//go:build !v02

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

// riverSys is River on a Postgres database of its own, dropped by close.
type riverSys struct {
	pg     *pgServer
	dbName string
	pool   *pgxpool.Pool
	client *river.Client[pgx.Tx]
}

// riverPool is River's pool size: the same 16 connections sqlstore's
// Postgres pool gets.
const riverPool = 16

// openRiver makes a database with River's tables. What it made is gone when
// it fails.
func openRiver(ctx context.Context, pgs *pgServer) (*riverSys, error) {
	r := &riverSys{pg: pgs}
	var err error
	if r.dbName, err = pgs.create(ctx, "river"); err != nil {
		return nil, err
	}
	if err = r.migrate(ctx); err != nil {
		closeAfter(ctx, r, &err)
		return nil, err
	}
	return r, nil
}

// migrate opens the pool and makes River's tables.
func (r *riverSys) migrate(ctx context.Context) error {
	dsn, err := r.pg.dsn(r.dbName)
	if err != nil {
		return err
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return errors.New("the Postgres DSN does not parse")
	}
	cfg.MaxConns = riverPool
	if r.pool, err = pgxpool.NewWithConfig(ctx, cfg); err != nil {
		return errors.New("open the River pool failed")
	}
	m, err := rivermigrate.New(riverpgxv5.New(r.pool), &rivermigrate.Config{Logger: quiet()})
	if err != nil {
		return err
	}
	if _, err := m.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return fmt.Errorf("river migrate: %w", err)
	}
	return nil
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// benchWorker is River's job body: record, return.
type benchWorker struct {
	river.WorkerDefaults[msg]
	rec *recorder
}

func (w *benchWorker) Work(_ context.Context, job *river.Job[msg]) error {
	w.rec.handle(job.Args)
	return nil
}

// start runs a client with conc workers on the default queue (the defaults
// otherwise), or an insert-only client when rec is nil. River fetches at most
// conc jobs, then pauses for fetch (0: its default, 100 ms): with 16 workers
// the default bounds it at 160 jobs a second, whatever the database can do.
func (r *riverSys) start(ctx context.Context, conc int, fetch time.Duration, rec *recorder) (enqueueFunc, error) {
	cfg := &river.Config{Logger: quiet(), FetchCooldown: fetch}
	if rec != nil {
		workers := river.NewWorkers()
		river.AddWorker(workers, &benchWorker{rec: rec})
		cfg.Workers = workers
		cfg.Queues = map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: conc}}
	}
	c, err := river.NewClient(riverpgxv5.New(r.pool), cfg)
	if err != nil {
		return nil, err
	}
	r.client = c
	if rec != nil {
		if err := c.Start(ctx); err != nil {
			return nil, err
		}
	}
	return func(ctx context.Context, m msg) error {
		_, err := c.Insert(ctx, m, nil)
		return err
	}, nil
}

// seedBacklog inserts n available jobs into a queue no client works, by
// River's own bulk insert (COPY), then refreshes the planner's statistics.
func (r *riverSys) seedBacklog(ctx context.Context, n, size int) (time.Duration, error) {
	start := time.Now()
	c, err := river.NewClient(riverpgxv5.New(r.pool), &river.Config{Logger: quiet()})
	if err != nil {
		return 0, err
	}
	m := padded(msg{K: "backlog"}, size)
	const chunk = 10_000
	params := make([]river.InsertManyParams, 0, chunk)
	for done := 0; done < n; done += chunk {
		params = params[:0]
		for i := range min(chunk, n-done) {
			mm := m
			mm.N = done + i
			params = append(params, river.InsertManyParams{Args: mm, InsertOpts: &river.InsertOpts{Queue: "backlog"}})
		}
		if _, err := c.InsertManyFast(ctx, params); err != nil {
			return 0, err
		}
	}
	if _, err := r.pool.Exec(ctx, "ANALYZE"); err != nil {
		return 0, err
	}
	return time.Since(start), nil
}

func (r *riverSys) close(ctx context.Context) error {
	var err error
	if r.client != nil {
		sctx, cancel := context.WithTimeout(ctx, time.Minute)
		err = r.client.Stop(sctx)
		cancel()
	}
	if r.pool != nil {
		r.pool.Close()
	}
	if r.dbName != "" {
		err = errors.Join(err, r.pg.drop(ctx, r.dbName))
	}
	return err
}
