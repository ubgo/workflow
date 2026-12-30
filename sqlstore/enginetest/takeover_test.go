package enginetest_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestATakeoverIsTriedAgain (SQLite): a pass of a process that died left its run
// running. The Begin that takes it over is refused at its first COMMIT by a
// reader, and tried again: it takes the run then.
func TestATakeoverIsTriedAgain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	path := enginetest.SQLite().Loc(t)
	open := func() *sqlstore.Store {
		s, err := sqlstore.Open(busyFile(t, path, "DELETE"), sqlite.Dialect{})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	dead := open()
	if err := dead.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	req := journal.BeginRequest{Run: "o", Flow: "order", Version: 1, Input: []byte(`1`), InputFP: "f", Now: time.Now(), Inline: true}
	if b, err := dead.Begin(ctx, req); err != nil || b.Lease == (journal.Lease{}) {
		t.Fatalf("the first pass: %+v %v", b, err)
	}
	next := open() // another process
	reader := busyFile(t, path, "DELETE")
	rows, err := reader.QueryContext(ctx, "SELECT name FROM sqlite_master")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("no table to read")
	}
	go func() { time.Sleep(150 * time.Millisecond); _ = rows.Close() }() // longer than one busy timeout
	b, err := next.Begin(ctx, req)
	if err != nil || b.Lease == (journal.Lease{}) {
		t.Fatalf("the takeover: %+v %v; want its lease: no pass of this process has the run", b.Lease, err)
	}
}
