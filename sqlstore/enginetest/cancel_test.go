package enginetest_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestCancelledWritesFreeTheStore cancels writes at random moments from
// many goroutines; afterwards a write must still go through at once. A
// write cut short by its caller's ctx must never leave the database locked.
func TestCancelledWritesFreeTheStore(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		be := e.Open(t, e.Loc(t)).Backend()
		var wg sync.WaitGroup
		for g := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range 150 {
					ctx, cancel := context.WithCancel(context.Background())
					go func() { time.Sleep(time.Duration(rand.IntN(400)) * time.Microsecond); cancel() }()
					_, _ = be.Create(ctx, engine.NewRun{ID: journal.NewRunID(), Flow: "f", Key: "", Instance: journal.NewInstanceID(), Writer: "w", Version: 1, Codec: "json", InputFP: "sha256:0"})
					_ = g
					_ = i
					cancel()
				}
			}()
		}
		wg.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		last := engine.NewRun{ID: journal.NewRunID(), Flow: "f", Instance: journal.NewInstanceID(), Writer: "w", Version: 1, Codec: "json", InputFP: "sha256:0"}
		_, err := be.Create(ctx, last)
		for refusedLogin(err) && ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
				_, err = be.Create(ctx, last)
			}
		}
		if err != nil {
			t.Fatalf("a write after the cancelled ones: %v", err)
		}
	})
}

// refusedLogin reports whether Postgres had no room for one more connection
// (SQLSTATE 53300), so the write never began. A write cancelled during its login
// or a statement gives its connection up at once, and the server ends it later:
// for a moment it has many more open than the pool may hold.
func refusedLogin(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "53300"
}
