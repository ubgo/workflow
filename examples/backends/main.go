// Command backends shows what each backend can do, puts a wrapper around one,
// and keeps runs in a storage of its own. It is the code of
// docs/layers/backends.md.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	_ "modernc.org/sqlite" // registers the driver "sqlite"
)

// capabilities are the optional abilities, with what each is for.
var capabilities = []struct {
	is  backend.Capability
	use string
}{
	{backend.CapQueue, "a worker for some queues only"},
	{backend.CapLimits, "LimitBy, SetLimit"},
	{backend.CapSchedules, "schedules"},
	{backend.CapPause, "pause a queue or a flow"},
	{backend.CapQuery, "list runs, cancel many"},
	{backend.CapView, "a run's page, reset previews"},
	{backend.CapPrune, "Retention"},
	{backend.CapMove, "move a run to a version"},
	{backend.CapFlowVersions, "set or ramp a flow's version"},
	{backend.CapNodes, "the list of workers"},
	{backend.CapNeeds, "warn of runs without a key"},
	{backend.CapTx, "start in your transaction"},
	{backend.CapNotify, "wake at another process's start"},
}

func abilities(w io.Writer, dir string) error {
	db, err := sql.Open("sqlite", filepath.Join(dir, "runs.db"))
	if err != nil {
		return err
	}
	defer db.Close()
	store, err := sqlstore.Open(db, sqlite.Dialect{})
	if err != nil {
		return err
	}
	say := map[bool]string{true: "yes", false: "no"}
	fmt.Fprintf(w, "%-14s %-32s %-7s %s\n", "ability", "for", "memory", "sqlstore")
	for _, c := range capabilities {
		fmt.Fprintf(w, "%-14s %-32s %-7s %s\n", c.is, c.use, say[backend.Has(memory.New(), c.is)], say[backend.Has(store.Backend(), c.is)])
	}
	return nil
}

// snippet:wrapper
// Timed is a backend that measures how long each claim of another one takes.
// It has every ability of the backend inside, because it embeds its type.
type Timed struct {
	*memory.Backend
	Took func(time.Duration)
}

// Claim implements backend.Backend.
func (t Timed) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	defer func(began time.Time) { t.Took(time.Since(began)) }(time.Now())
	return t.Backend.Claim(ctx, req)
}

// snippet:end

func wrapped(ctx context.Context, w io.Writer) error {
	hello := workflow.Define("hello", func(ctx workflow.Ctx, name string) (string, error) { return "hello " + name, nil })
	var mu sync.Mutex
	claims := 0
	// snippet:wrapped
	eng := engine.New(Timed{Backend: memory.New(), Took: func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		claims++
	}})
	// snippet:end
	worker := eng.Worker()
	if err := worker.Register(hello); err != nil {
		return err
	}
	ctx, stop := context.WithCancelCause(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); stop(worker.Start(ctx)) }()
	defer func() { stop(nil); <-ended }()
	run, err := hello.Start(ctx, eng, "alice")
	if err != nil {
		return err
	}
	out, err := run.Result(ctx)
	mu.Lock()
	defer mu.Unlock()
	fmt.Fprintf(w, "%s, claims were timed: %v\n", out, claims > 0)
	return err
}

func run(ctx context.Context, w io.Writer) error {
	dir, err := os.MkdirTemp("", "backends")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err := abilities(w, dir); err != nil {
		return err
	}
	return errors.Join(wrapped(ctx, w), ownStore(ctx, w, dir))
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
