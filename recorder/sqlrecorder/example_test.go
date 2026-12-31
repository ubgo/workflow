package sqlrecorder_test

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// A history in Postgres that keeps calls for half a year and runs for two
// years, and moves what it deletes to its archive table. This example only
// compiles, since it needs a server.
func ExampleNew() {
	ctx := context.Background()
	var db *sql.DB // that you opened with your driver

	history, err := sqlrecorder.New(db, sqlrecorder.Postgres, sqlrecorder.WithArchiveTable())
	if err != nil {
		log.Fatal(err)
	}
	if err := history.Migrate(ctx); err != nil { // creates the tables that are missing
		log.Fatal(err)
	}
	rec, err := recorder.New(history)
	if err != nil {
		log.Fatal(err)
	}
	_ = rec // see the example of package recorder

	month := 30 * 24 * time.Hour
	keep := recorder.Retention{Rule: recorder.Rule{Calls: 6 * month, Runs: 24 * month}}
	if _, err := history.Prune(ctx, time.Now(), keep); err != nil { // a Reconciler with WithRetention does it for you
		log.Fatal(err)
	}
}

// The SQL of the tables, for a pipeline that creates them in place of Migrate.
// It asks the database nothing.
func ExampleStore_Schema() {
	history, err := sqlrecorder.New(new(sql.DB), sqlrecorder.Postgres, sqlrecorder.WithPrefix("shop_"))
	if err != nil {
		log.Fatal(err)
	}
	for _, stmt := range history.Schema() {
		what, _, _ := strings.Cut(stmt, " (")
		fmt.Println(what)
	}
	// Output:
	// CREATE TABLE IF NOT EXISTS shop_runs
	// CREATE TABLE IF NOT EXISTS shop_calls
	// CREATE TABLE IF NOT EXISTS shop_labels
	// CREATE TABLE IF NOT EXISTS shop_archive
	// CREATE TABLE IF NOT EXISTS shop_archive_calls
	// CREATE TABLE IF NOT EXISTS shop_archive_left
	// CREATE INDEX IF NOT EXISTS shop_runs_created ON shop_runs
	// CREATE INDEX IF NOT EXISTS shop_runs_ended ON shop_runs
	// CREATE INDEX IF NOT EXISTS shop_runs_flow ON shop_runs
	// CREATE INDEX IF NOT EXISTS shop_labels_kv ON shop_labels
	// CREATE INDEX IF NOT EXISTS shop_archive_ended ON shop_archive
}
