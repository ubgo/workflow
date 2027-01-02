// Command seedbank stores seeds for farms and sells shares of their harvests. Every long
// piece of its work is a flow of github.com/ubgo/workflow, saved in the app's SQLite file.
package main

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/lib/ratelimit"
	"github.com/ubgo/workflow/sqlstore"
)

const (
	day = 24 * time.Hour
	// keepFor is how long a lot that was thrown away, and every run that ended, is kept.
	keepFor = 5 * 365 * day
	// coldQueue is the queue of the visits to the cold room, which one worker alone serves.
	coldQueue = "coldroom"
	labBucket = "lab"
)

// Keys are the secrets that keep names and accounts unreadable. Column is for the app's own
// tables, the other two are for what the library saves.
type Keys struct{ Seal, Hash, Column []byte }

// Config is what main and a test choose.
type Config struct {
	Dir     string
	Keys    Keys
	Clock   clock.Clock // nil: real time
	Places  int         // in the cold store
	Lab     *Lab        // nil: a new one
	OldOnly bool        // run as the release before: it knows only version 1 of a lot
	Log     *slog.Logger
}

// App is the seed bank in one process.
type App struct {
	cfg   Config
	clk   clock.Clock
	db    *sql.DB
	store *sqlstore.Store
	codec workflow.Codec
	eng   *engine.Engine
	bank  *Bank
	lab   *Lab
	limit *ratelimit.Limit
	seal  cipher.AEAD
	log   *slog.Logger
	flows
}

const schema = `
CREATE TABLE IF NOT EXISTS offers (
  id TEXT PRIMARY KEY, farm TEXT NOT NULL, kind TEXT NOT NULL, grams INTEGER NOT NULL, who BLOB NOT NULL,
  run TEXT NOT NULL, open INTEGER NOT NULL DEFAULT 1, round INTEGER NOT NULL DEFAULT 1,
  parcel TEXT NOT NULL DEFAULT '', warm INTEGER NOT NULL DEFAULT 0, testing TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS places (no INTEGER PRIMARY KEY, lot TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS place_queue (lot TEXT PRIMARY KEY, run TEXT NOT NULL, warm INTEGER NOT NULL, asked INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS lots (id TEXT PRIMARY KEY, farm TEXT NOT NULL, kind TEXT NOT NULL, grams INTEGER NOT NULL,
  run TEXT NOT NULL, gone INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS sales (name TEXT PRIMARY KEY, run TEXT NOT NULL, state TEXT NOT NULL, shares INTEGER NOT NULL, cents INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS seats (run TEXT NOT NULL, buyer TEXT NOT NULL, PRIMARY KEY (run, buyer));
CREATE TABLE IF NOT EXISTS reports (month TEXT PRIMARY KEY, lots INTEGER NOT NULL);`

// openApp opens the database, makes the tables and builds the engine. It starts nothing.
func openApp(ctx context.Context, cfg Config, opts ...engine.Option) (*App, error) {
	a := &App{cfg: cfg, clk: cfg.Clock, lab: cfg.Lab, log: cfg.Log}
	if a.clk == nil {
		a.clk = clock.Real{}
	}
	if a.lab == nil {
		a.lab = newLab()
	}
	if a.log == nil {
		a.log = slog.Default()
	}
	if a.cfg.Places == 0 {
		a.cfg.Places = 500
	}
	block, err := aes.NewCipher(cfg.Keys.Column)
	if err != nil {
		return nil, err
	}
	if a.seal, err = cipher.NewGCM(block); err != nil {
		return nil, err
	}
	a.codec, err = codec.Encrypted(codec.JSON(), codec.Keys{
		Seal: []codec.Key{{ID: "s1", Secret: cfg.Keys.Seal}},
		Hash: []codec.Key{{ID: "h1", Secret: cfg.Keys.Hash}},
	})
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(cfg.Dir, "pictures"), 0o700); err != nil {
		return nil, err
	}
	// _txlock=immediate: some transactions of the app read before they write.
	a.db, err = sql.Open("sqlite", filepath.Join(cfg.Dir, "seedbank.db")+
		"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	if a.bank, err = openBank(filepath.Join(cfg.Dir, "bank.db")); err != nil {
		return nil, errors.Join(err, a.db.Close())
	}
	if err := a.prepare(ctx, opts); err != nil {
		return nil, errors.Join(err, a.close())
	}
	return a, nil
}

func (a *App) prepare(ctx context.Context, opts []engine.Option) error {
	if _, err := a.db.ExecContext(ctx, schema); err != nil {
		return err
	}
	if _, err := a.db.ExecContext(ctx, `WITH RECURSIVE n(no) AS (SELECT 1 UNION ALL SELECT no + 1 FROM n WHERE no < ?)
		INSERT INTO places (no) SELECT no FROM n WHERE true ON CONFLICT DO NOTHING`, a.cfg.Places); err != nil {
		return err
	}
	// The ministry gets its first list for the month after the one in which the app began.
	if _, err := a.db.ExecContext(ctx, `INSERT INTO reports (month, lots) SELECT ?, 0 WHERE NOT EXISTS (SELECT 1 FROM reports)`,
		a.clk.Now().In(nairobi()).Format(monthForm)); err != nil {
		return err
	}
	storeOpts := []sqlstore.Option{sqlstore.WithLogger(a.log)}
	if a.cfg.Clock != nil {
		storeOpts = append(storeOpts, sqlstore.WithClock(a.cfg.Clock))
	}
	var err error
	if a.store, err = sqlstore.Open(a.db, sqlite.Dialect{}, storeOpts...); err != nil {
		return err
	}
	if err := a.store.Migrate(ctx); err != nil {
		return err
	}
	// 30 calls in any 60 seconds: a bucket lets its whole capacity through at once and its
	// leak besides, so the two together must stay at 30.
	a.limit, err = ratelimit.New(buckets{a.store.Buckets()}, ratelimit.BucketSpec{Capacity: 5, LeakPerSecond: 25.0 / 60}, ratelimit.WithClock(a.clk))
	if err != nil {
		return err
	}
	all := append([]engine.Option{engine.Codec(a.codec), engine.Logger(a.log), engine.Retention(keepFor),
		engine.InterceptStart(warmFirst)}, opts...)
	if a.cfg.Clock != nil {
		all = append(all, engine.Clock(a.cfg.Clock))
	}
	a.eng = engine.New(a.store.Backend(), all...)
	a.define()
	return nil
}

func (a *App) close() error { return errors.Join(a.db.Close(), a.bank.db.Close()) }

// inline is the store for package undo and for reading payloads.
func (a *App) inline() journal.InlineStore { return journal.WithCodec(a.store, a.codec) }

// workers makes the two workers: one for the cold room, whose single slot lets the runs ask
// for the room one after the other by priority, and one for all the rest.
func (a *App) workers() ([]*engine.Worker, error) {
	rest := a.eng.Worker(engine.Queues(""), engine.Slots(20))
	cold := a.eng.Worker(engine.Queues(coldQueue), engine.Slots(1))
	if err := errors.Join(rest.Register(a.definitions()...), cold.Register(a.visit)); err != nil {
		return nil, err
	}
	// The first workday is the 4th at the latest, after a holiday on a Friday. The body finds it:
	// a cron expression cannot say it.
	return []*engine.Worker{rest, cold}, rest.Schedule(workflow.Schedule(a.ministry, "monthly",
		cron.Spec{Expr: "30 8 1-4 * *", Loc: nairobi()}, "", workflow.Misfire(workflow.FireOnce, 0), workflow.Revision(1)))
}

// warmFirst gives a visit for a warm parcel a higher priority than its parent has.
func warmFirst(ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
	if req.Flow == visitName {
		var v Visit
		if json.Unmarshal(req.Input, &v) == nil && v.Warm {
			req.Priority = 10
		}
	}
	return next(ctx, req)
}

// tx runs fn in one transaction of the app's database.
func (a *App) tx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// sealed and opened are for the one column with names and accounts; id ties it to its row.
func (a *App) sealed(id string, v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, a.seal.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return a.seal.Seal(nonce, nonce, b, []byte(id)), nil
}

func (a *App) opened(id string, b []byte, v any) error {
	if len(b) < a.seal.NonceSize() {
		return errors.New("the sealed column is too short")
	}
	plain, err := a.seal.Open(nil, b[:a.seal.NonceSize()], b[a.seal.NonceSize():], []byte(id))
	if err != nil {
		return err
	}
	return json.Unmarshal(plain, v)
}

// buckets is the adapter between the store's buckets and package ratelimit.
type buckets struct{ b *sqlstore.Buckets }

func (b buckets) Take(ctx context.Context, key string, s ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
	return b.b.Take(ctx, key, s.Capacity, s.LeakPerSecond, cost)
}

func (b buckets) Reserve(ctx context.Context, key string, s ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
	return b.b.Reserve(ctx, key, s.Capacity, s.LeakPerSecond, cost)
}

func (b buckets) Observe(ctx context.Context, key string, s ratelimit.BucketSpec, level float64, _ time.Time) error {
	return b.b.Observe(ctx, key, s.Capacity, s.LeakPerSecond, level)
}

// newKeys makes secrets, for `seedbank keygen`, the demo and the tests.
func newKeys() Keys {
	k := Keys{make([]byte, 32), make([]byte, 32), make([]byte, 32)}
	for _, b := range [][]byte{k.Seal, k.Hash, k.Column} {
		_, _ = rand.Read(b) // it never fails
	}
	return k
}

// keysFromEnv reads the three secrets as hex. They are never on a command line.
func keysFromEnv() (Keys, error) {
	var k Keys
	for name, to := range map[string]*[]byte{"SEEDBANK_SEAL_KEY": &k.Seal, "SEEDBANK_HASH_KEY": &k.Hash, "SEEDBANK_COLUMN_KEY": &k.Column} {
		b, err := hex.DecodeString(os.Getenv(name))
		if err != nil || len(b) != 32 {
			return k, fmt.Errorf("%s must be 32 bytes in hex: see `seedbank keygen`", name)
		}
		*to = b
	}
	return k, nil
}
