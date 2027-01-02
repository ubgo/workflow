package pgnotify

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // registers "pgx"
)

// pool opens the Postgres the tests run on (WFTEST_PG_DSN), or skips.
func pool(t *testing.T) *sql.DB {
	dsn := os.Getenv("WFTEST_PG_DSN")
	if dsn == "" && os.Getenv("WFTEST_NEED_PG") != "" {
		t.Fatal("WFTEST_NEED_PG is set, and WFTEST_PG_DSN is not")
	}
	if dsn == "" {
		t.Skip("WFTEST_PG_DSN is not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestNotifyWakes: Listen wakes once when subscribed, then once per Notify
// from another connection, and returns nil when its ctx ends.
func TestNotifyWakes(t *testing.T) {
	db := pool(t)
	n := New(db)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	lctx, stop := context.WithCancel(ctx)
	wakes := make(chan struct{}, 16)
	done := make(chan error, 1)
	go func() { done <- n.Listen(lctx, "pgnotify_test", func() { wakes <- struct{}{} }) }()
	wait := func(what string) {
		select {
		case <-wakes:
		case <-ctx.Done():
			t.Fatalf("no wake %s", what)
		}
	}
	wait("on subscribe")
	// Notify until one arrives: the LISTEN may still be on its way.
	for i := 0; ; i++ {
		if err := n.Notify(ctx, "pgnotify_test"); err != nil {
			t.Fatal(err)
		}
		select {
		case <-wakes:
		case <-time.After(200 * time.Millisecond):
			if i < 20 {
				continue
			}
			t.Fatal("no wake from a notification")
		}
		break
	}
	if err := New(db).Notify(ctx, "pgnotify_other"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-wakes:
		t.Fatal("woken by another channel")
	case <-time.After(300 * time.Millisecond):
	}
	stop()
	if err := <-done; err != nil {
		t.Fatalf("Listen after its ctx ended: %v", err)
	}
}

// TestListenNeedsPgx: on a pool whose driver is not pgx's stdlib one,
// Listen returns ErrDriver.
func TestListenNeedsPgx(t *testing.T) {
	db := sql.OpenDB(fakeConnector{})
	defer db.Close()
	err := New(db).Listen(context.Background(), "x", func() { t.Fatal("woken") })
	if !errors.Is(err, ErrDriver) {
		t.Fatalf("Listen: %v, want ErrDriver", err)
	}
}
