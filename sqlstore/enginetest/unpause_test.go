package enginetest_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/pgnotify"
)

// TestUnpauseWakesOtherProcesses (design 6.6, round 3 review M7): an
// unpause written by another process makes the runs it covers claimable,
// so it sends the wake notification; a listening worker picks the run up
// well before its poll.
func TestUnpauseWakesOtherProcesses(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	e := enginetest.Postgres(dsn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	listenDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listenDB.Close() })

	reached := make(chan struct{}, 1)
	fl := workflow.Define("unpause-wake", func(ctx workflow.Ctx, in string) (string, error) {
		reached <- struct{}{}
		return in, nil
	})
	loc := e.Loc(t)
	a := e.Open(t, loc, sqlstore.WithListener(pgnotify.New(listenDB)))
	b := e.Open(t, loc)
	target := engine.PauseTarget{Flow: "unpause-wake"}
	if err := b.Backend().SetPaused(ctx, target, true); err != nil {
		t.Fatal(err)
	}
	wA := engine.New(a.Backend(), engine.Poll(slowPoll), engine.Node("listener")).Worker()
	if err := wA.Register(fl); err != nil {
		t.Fatal(err)
	}
	engB := engine.New(b.Backend(), engine.Poll(slowPoll), engine.Node("writer"))
	runWorker(t, ctx, wA)
	time.Sleep(time.Second) // A's first pass is done and it is listening
	if _, err := fl.Start(ctx, engB, "x"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reached:
		t.Fatal("a paused run ran")
	case <-time.After(time.Second): // the start's own wake found nothing claimable
	}
	since := time.Now()
	if err := b.Backend().SetPaused(ctx, target, false); err != nil {
		t.Fatal(err)
	}
	within(t, reached, since, "an unpause from another process")
}
