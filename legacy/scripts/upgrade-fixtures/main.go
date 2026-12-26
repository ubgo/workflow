// Command upgrade-fixtures makes the database the upgrade tests start from
// (sqlstore/enginetest TestUpgrade_*): every table of the previous release
// of sqlstore, its outbox and recorder/sqlrecorder (with the archive table),
// migrated by that release and holding rows written through its API, so the
// tests can prove the next start of this release renames them in place.
// It requires the published modules of that release (go.mod), never this
// repository's code, and is run by make.sh, which dumps the result.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/ubgo/sqlb"
	drivermysql "github.com/ubgo/sqlb/contrib/driver-mysql"
	driverpgx "github.com/ubgo/sqlb/contrib/driver-pgx"
	driversqlite "github.com/ubgo/sqlb/contrib/driver-sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/events"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

func main() {
	engine := flag.String("engine", "", "postgres, mysql or sqlite")
	dsn := flag.String("dsn", "", "the database's DSN, or the SQLite file")
	prefix := flag.String("prefix", "", "table prefix; empty is each module's default")
	flag.Parse()
	if err := run(context.Background(), *engine, *dsn, *prefix); err != nil {
		fmt.Fprintln(os.Stderr, "upgrade-fixtures:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, engine, dsn, prefix string) error {
	var db *sql.DB
	var err error
	var d sqlb.Dialect
	var rd sqlrecorder.Dialect
	switch engine {
	case "postgres":
		db, err = driverpgx.Open(dsn)
		d, rd = sqlb.PostgresDialect{}, sqlrecorder.Postgres
	case "mysql":
		db, err = drivermysql.Open(dsn)
		d, rd = sqlb.MySQLDialect{}, sqlrecorder.MySQL
	case "sqlite":
		db, err = driversqlite.Open(dsn)
		d, rd = sqlb.SQLiteDialect{}, sqlrecorder.SQLite
	default:
		return fmt.Errorf("unknown engine %q", engine)
	}
	if err != nil {
		return err
	}
	defer db.Close()
	opts := []sqlstore.Option{sqlstore.WithEnqueueOnly()}
	var oopts []outbox.Option
	ropts := []sqlrecorder.Option{sqlrecorder.WithArchiveTable()}
	if prefix != "" {
		opts = append(opts, sqlstore.WithTablePrefix(prefix))
		oopts = append(oopts, outbox.WithTablePrefix(prefix))
		ropts = append(ropts, sqlrecorder.WithTablePrefix(prefix+"rec_"))
	}
	c, err := sqlstore.New(db, d, opts...)
	if err != nil {
		return err
	}
	for _, m := range []func(context.Context) error{c.Migrate, c.AggregateStore().Migrate, c.LineageStore().Migrate, c.DisableStore().Migrate} {
		if err := m(ctx); err != nil {
			return err
		}
	}
	ob, err := outbox.New(db, d, oopts...)
	if err != nil {
		return err
	}
	if err := ob.Migrate(ctx); err != nil {
		return err
	}
	rec, err := sqlrecorder.New(db, rd, ropts...)
	if err != nil {
		return err
	}
	if err := rec.Migrate(ctx); err != nil {
		return err
	}

	// Rows in the tables the naming convention renames and in the ones it keeps. The
	// workflow is registered for its schedule; nothing runs it.
	if err := c.Register(workflow.Workflow{Name: "invoice", Steps: []workflow.Step{{Name: "bill", Run: workflow.Define(func(context.Context, struct{}) (string, error) { return "", nil })}}}); err != nil {
		return err
	}
	first, err := c.Enqueue(ctx, workflow.Job{Workflow: "invoice", IdempotencyKey: "order-1", Labels: map[string]string{"region": "eu"}, Payload: []byte(`{"order":1}`)})
	if err != nil {
		return err
	}
	if _, err := c.Enqueue(ctx, workflow.Job{Workflow: "invoice", RunAt: time.Now().Add(time.Hour)}); err != nil {
		return err
	}
	if _, err := c.Schedule(ctx, workflow.Schedule{Name: "nightly", Workflow: "invoice", Cron: "@daily", Location: time.UTC}); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	for i := range 2 {
		if _, err := ob.Write(ctx, tx, workflow.Job{Workflow: "notify", Payload: fmt.Appendf(nil, `{"n":%d}`, i)}); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for i, v := range []string{"v1", "v2"} {
		if err := c.LineageStore().Record(ctx, events.Lineage{Kind: events.LineageProduced, Dataset: "warehouse.orders", Version: v, Workflow: "invoice", At: time.Unix(int64(1_800_000_000+i), 0)}); err != nil {
			return err
		}
	}
	if err := c.JournalStore().Save(ctx, first.RunID, "step-a", []byte("saved")); err != nil {
		return err
	}
	if _, err := c.DataStore().Put(ctx, workflow.DataScope{Kind: workflow.ScopeGlobal}, "limit", []byte("10"), 0); err != nil {
		return err
	}
	if _, _, err := c.Inbox().Claim(ctx, workflow.InboxKey{Consumer: "billing", ID: "msg-1"}, time.Minute, time.Now()); err != nil {
		return err
	}
	return rec.UpsertRun(ctx, recorder.RunWrite{Ref: first, Workflow: "invoice", Queue: "default", Status: workflow.StatusQueued, At: time.Now()})
}
