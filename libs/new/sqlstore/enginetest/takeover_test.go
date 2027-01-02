package enginetest_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestATakeoverIsTriedAgain (SQLite): a pass of a process that died left its run
// running. The Begin that takes it over is refused at its first COMMIT by a
// reader, which goes only when the next transaction begins, and tried again: it
// takes the run then.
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
	var hook atomic.Pointer[func(string)]
	f := faults{every: func(q string) {
		if fn := hook.Load(); fn != nil {
			(*fn)(q)
		}
	}}
	next := openFaulty(t, enginetest.SQLite(), dead, path+"?_pragma=busy_timeout(100)&_pragma=journal_mode(DELETE)", "", &f) // another process
	reader := busyFile(t, path, "DELETE")
	rows, err := reader.QueryContext(ctx, "SELECT name FROM sqlite_master")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("no table to read")
	}
	commits, leaves := 0, 0
	each := func(q string) {
		switch {
		case q == "COMMIT":
			commits++
		case q == "BEGIN" && commits == 1: // the first COMMIT was refused
			leaves++
			_ = rows.Close()
		}
	}
	hook.Store(&each)
	b, err := next.Begin(ctx, req)
	if err != nil || b.Lease == (journal.Lease{}) {
		t.Fatalf("the takeover: %+v %v; want its lease: no pass of this process has the run", b.Lease, err)
	}
	if leaves == 0 {
		t.Error("the first COMMIT was not refused: this test shows nothing")
	}
}
