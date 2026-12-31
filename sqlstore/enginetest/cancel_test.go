package enginetest_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestCancelledWritesFreeTheStore cancels writes of eight writers wherever they are:
// each that goes through cancels the one its neighbour is at. Afterwards a write must
// still go through at once. A write cut short by its caller's ctx must never leave the
// database locked.
func TestCancelledWritesFreeTheStore(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		be := e.Open(t, e.Loc(t)).Backend()
		var wg sync.WaitGroup
		var cut, whole atomic.Int32
		var now [8]atomic.Pointer[context.CancelFunc] // ends the write each writer is at
		for g := range now {
			wg.Go(func() {
				for range 150 {
					ctx, cancel := context.WithCancel(context.Background())
					now[g].Store(&cancel)
					_, err := be.Create(ctx, backend.NewRun{ID: journal.NewRunID(), Flow: "f", Instance: journal.NewInstanceID(), Writer: "w", Version: 1, Codec: "json", InputFP: "sha256:0"})
					switch {
					case err == nil:
						whole.Add(1)
						if next := now[(g+1)%len(now)].Load(); next != nil {
							(*next)()
						}
					case ctx.Err() != nil:
						cut.Add(1)
					case !refusedLogin(err):
						t.Errorf("a write nobody cut short: %v", err)
					}
					cancel()
				}
			})
		}
		wg.Wait()
		t.Logf("%d writes were cut short, %d went through", cut.Load(), whole.Load())
		if cut.Load() == 0 || whole.Load() == 0 {
			t.Error("the writes were all cut short, or none was: this shows nothing")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		last := backend.NewRun{ID: journal.NewRunID(), Flow: "f", Instance: journal.NewInstanceID(), Writer: "w", Version: 1, Codec: "json", InputFP: "sha256:0"}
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

// TestAWriteBegunOnSQLiteIsNotCutShort ends the caller's ctx just before each
// statement of a write in turn: from BEGIN on, the write is carried through. One
// cut short in the middle could leave the file locked (Store.whole).
func TestAWriteBegunOnSQLiteIsNotCutShort(t *testing.T) {
	e := enginetest.SQLite()
	loc := e.Loc(t)
	healthy := e.Open(t, loc)
	var fl faults
	be := openFaulty(t, e, healthy, loc+"?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)", loc, &fl).Backend()
	create := func(ctx context.Context) error {
		_, err := be.Create(ctx, backend.NewRun{ID: journal.NewRunID(), Flow: "f", Instance: journal.NewInstanceID(), Writer: "w", Version: 1, Codec: "json", InputFP: "sha256:0"})
		return err
	}
	if err := create(context.Background()); err != nil { // the store reads the database's clock before its first write
		t.Fatal(err)
	}
	begun, committed := false, false
	for at := 1; ; at++ {
		ctx, cancel := context.WithCancel(context.Background())
		fl.before(at, cancel)
		err := create(ctx)
		hit := fl.off()
		cancel()
		if hit == "" { // the write has fewer statements
			break
		}
		begun = begun || hit == "BEGIN"
		committed = committed || hit == "COMMIT"
		if begun && err != nil {
			t.Errorf("the ctx ended before statement %d (%s): %v", at, hit, err)
		}
	}
	if !begun || !committed {
		t.Fatalf("the write was not seen to begin and commit: %t, %t", begun, committed)
	}
}
