package outboxtest

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
	"github.com/ubgo/workflow/sqlstore/pgxtx"
)

// TestWriteOnPgxTx: outbox.Write through pgxtx keeps the start inside the
// app's pgx transaction: gone on rollback, relayed and run once on commit.
func TestWriteOnPgxTx(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("WFTEST_PG_DSN is not set")
	}
	r := newRig(t, enginetest.Postgres(dsn))
	test := t.Name()
	c, err := pgx.Connect(r.ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	for _, commit := range []bool{false, true} {
		tx, err := c.Begin(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		err = pgxtx.Run(r.ctx, tx, func(stx *sql.Tx) error {
			_, err := outbox.Write(r.ctx, r.ob, stx, ship, order{Test: test, ID: "p"}, outbox.Key("pgx-p"))
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if commit {
			err = tx.Commit(r.ctx)
		} else {
			err = tx.Rollback(r.ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		want := 0
		if commit {
			want = 1
		}
		if got := r.pending(t); got != want {
			t.Fatalf("commit=%v: %d entries, want %d", commit, got, want)
		}
	}
	relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
		t.Fatalf("flush: %d, %v", n, err)
	}
	if _, err := ship.Attach(r.eng, ship.Key("pgx-p")).Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	if n := ran(test + "/p"); n != 1 {
		t.Fatalf("ran %d times, want once", n)
	}
}
