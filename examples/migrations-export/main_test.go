package main

import (
	"context"
	"testing"

	"github.com/ubgo/workflow/examples/internal/capture"
)

// TestRun runs the program and checks the lines the guide shows.
func TestRun(t *testing.T) {
	out, err := capture.Stdout(func() error { return run(context.Background()) })
	if err != nil {
		t.Fatal(err)
	}
	want := `ledger after Migrate:
  ubgo/workflow/sqlstore baseline x15
  ubgo/workflow/sqlstore change x38
  ubgo/workflow/sqlstore state x1
  ubgo/workflow/sqlstore statement x4
  ubgo/workflow/sqlstore step x1
  ubgo/workflow/sqlstore/bucket baseline x1
  ubgo/workflow/sqlstore/bucket change x1
  ubgo/workflow/sqlstore/bucket state x1
  ubgo/workflow/sqlstore/data baseline x1
  ubgo/workflow/sqlstore/data change x1
  ubgo/workflow/sqlstore/data state x1
  ubgo/workflow/sqlstore/debounce baseline x1
  ubgo/workflow/sqlstore/debounce change x1
  ubgo/workflow/sqlstore/debounce state x1
  ubgo/workflow/sqlstore/inbox baseline x1
  ubgo/workflow/sqlstore/inbox change x1
  ubgo/workflow/sqlstore/inbox state x1
  ubgo/workflow/sqlstore/journal baseline x1
  ubgo/workflow/sqlstore/journal change x1
  ubgo/workflow/sqlstore/journal state x1
  ubgo/workflow/sqlstore/output baseline x1
  ubgo/workflow/sqlstore/output change x1
  ubgo/workflow/sqlstore/output state x1
  ubgo/workflow/sqlstore/unique baseline x2
  ubgo/workflow/sqlstore/unique change x2
  ubgo/workflow/sqlstore/unique state x1
one Auto call: 52 changes, 9 owners
wrote sqlstore_install.sql: 68 statements
started on a schema applied without Migrate
ledger after UniqueStore.Migrate:
  ubgo/workflow/sqlstore/unique baseline x2
  ubgo/workflow/sqlstore/unique change x2
  ubgo/workflow/sqlstore/unique state x1
owners Client.Migrate applies:
  ubgo/workflow/sqlstore, tables: 38
  ubgo/workflow/sqlstore/unique, tables: 2
  ubgo/workflow/sqlstore/debounce, tables: 1
  ubgo/workflow/sqlstore/output, tables: 1
  ubgo/workflow/sqlstore/journal, tables: 1
  ubgo/workflow/sqlstore/bucket, tables: 1
  ubgo/workflow/sqlstore/data, tables: 1
  ubgo/workflow/sqlstore/inbox, tables: 1
Outbox.Migrate applies ubgo/workflow/sqlstore/outbox
refused, the database has: [generation 3]
Start refused too: sqlstore: the database schema is newer than this code
postgres: CREATE TABLE "jobs"."wf_attempt_err_nodes" ("run_id" VARCHAR(64) NOT NULL, "step" VARCHAR(191) NOT NULL, "attempt" BIGINT NOT NULL, "node" VARCHAR(191) NOT NULL, PRIMARY KEY ("run_id", "step", "attempt"))
sqlite: workflow: WithSchema on sqlite unsupported by this driver: only Postgres has schemas inside a database; on MySQL point the pool at the database
`
	if got := out; got != want {
		t.Errorf("output =\n%s\nwant\n%s", got, want)
	}
}
