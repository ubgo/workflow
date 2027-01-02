package outboxtest

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// skewHour is how far the database's clock is set ahead of every process's.
const skewHour = time.Hour

// skewedDB is a pool on the rig's Postgres database whose clock_timestamp()
// runs skewHour ahead: a function of that name in a schema searched before
// pg_catalog. To the outbox on this pool, the database's clock and the
// process's differ by an hour, as two machines' clocks can.
func skewedDB(t *testing.T, r *rig) *sql.DB {
	schema := "skew_" + r.loc
	ctx := r.ctx
	if _, err := r.st.DB().ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = r.st.DB().ExecContext(context.Background(), "DROP SCHEMA "+schema+" CASCADE") })
	if _, err := r.st.DB().ExecContext(ctx, "CREATE FUNCTION "+schema+".clock_timestamp() RETURNS timestamptz LANGUAGE sql AS "+
		"'SELECT pg_catalog.clock_timestamp() + interval ''1 hour'''"); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgx.ParseConfig(os.Getenv("WFTEST_PG_DSN"))
	if err != nil {
		t.Fatal("parse the test DSN") // never print it
	}
	cfg.RuntimeParams["search_path"] = schema + ", pg_catalog, public"
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// dbNow is the database's own clock (the rig's pool, not skewed), in Unix
// nanoseconds.
func (r *rig) dbNow(t *testing.T) int64 {
	var us int64
	if err := r.st.DB().QueryRowContext(r.ctx, "SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000 AS BIGINT)").Scan(&us); err != nil {
		t.Fatal(err)
	}
	return us * 1000
}

// near fails when got is more than a second from want.
func near(t *testing.T, what string, got, want int64) {
	t.Helper()
	if d := time.Duration(got - want); d > time.Second || d < -time.Second {
		t.Fatalf("%s is %s off the database's clock", what, d)
	}
}

// TestRelayDatabaseClock: without WithClock, a written entry's due time, the
// claim's due check and a failed entry's backoff all read the database's
// clock, not the process's. The outbox here sees a database clock an hour
// ahead of the process: the entry is due an hour from the process's now,
// is claimed at once, and a failure's retry is due a minute after the
// database's now. With the process's clock the entry would be due now, and
// a claim judged on it would leave an entry due an hour later untouched.
// SQLite lives on the one machine whose clock it reads, so this is
// Postgres only.
func TestRelayDatabaseClock(t *testing.T) {
	for _, e := range enginetest.Engines() {
		if e.Name != "postgres" {
			continue
		}
		t.Run(e.Name, func(t *testing.T) {
			e.Need(t)
			r := newRig(t, e)
			test := t.Name()
			db := skewedDB(t, r)
			ob, err := outbox.New(db, pg.Dialect{}, outbox.WithTablePrefix(r.loc))
			if err != nil {
				t.Fatal(err)
			}
			write := func(in order) string {
				tx, err := db.BeginTx(r.ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				id, err := outbox.Write(r.ctx, ob, tx, ship, in, outbox.Key("skew-key"), outbox.KeepKey()) // kept: the first run may end before the second start
				if err != nil {
					_ = tx.Rollback()
					t.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
				return id
			}
			write(order{Test: test, ID: "first"})
			bad := write(order{Test: test, ID: "second"}) // the same key, another input: refused
			var due int64
			if err := r.st.DB().QueryRowContext(r.ctx, r.q("SELECT due FROM "+r.table()+" WHERE id = ?"), bad).Scan(&due); err != nil {
				t.Fatal(err)
			}
			near(t, "a written entry's due time", due, r.dbNow(t)+int64(skewHour))
			relay, err := ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, outbox.WithBackoff(time.Minute, time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
				t.Fatalf("flush: %d, %v; want 1 (the claim judged on the database's clock)", n, err)
			}
			if err := r.st.DB().QueryRowContext(r.ctx, r.q("SELECT due FROM "+r.table()+" WHERE id = ?"), bad).Scan(&due); err != nil {
				t.Fatal(err)
			}
			near(t, "a failed entry's retry time", due, r.dbNow(t)+int64(skewHour+time.Minute))
		})
	}
}

// TestWriteInjectedClock: WithClock still wins over the database's clock,
// for tests that move time by hand.
func TestWriteInjectedClock(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		at := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
		var opts []outbox.Option
		if e.Name == "postgres" {
			opts = append(opts, outbox.WithTablePrefix(r.loc))
		}
		ob, err := outbox.New(r.st.DB(), e.Dialect(), append(opts, outbox.WithClock(clock.NewFake(at)))...)
		if err != nil {
			t.Fatal(err)
		}
		r.ob = ob
		id := r.write(t, true, ship, order{Test: t.Name(), ID: "c"})
		var due int64
		if err := r.st.DB().QueryRowContext(r.ctx, r.q("SELECT due FROM "+r.table()+" WHERE id = ?"), id).Scan(&due); err != nil {
			t.Fatal(err)
		}
		if due != at.UnixNano() {
			t.Fatalf("due %s, want the injected clock's %s", time.Unix(0, due).UTC(), at)
		}
	})
}
