package enginetest_test

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestTheAppWritesBesideABusyStore: stores that write without a pause leave a SQLite file
// free now and then, so the app's own writes get in, with the busy timeout that the docs
// name. SQLite has no line for its one write lock: an app that found it taken slept, found
// it taken again, and was refused with "database is locked" in the end.
//
// A store's writes here are long ones, with next to no time between two of them, so that
// luck seldom helps a write that sleeps. Two stores have a gate each, as two programs do.
func TestTheAppWritesBesideABusyStore(t *testing.T) {
	const writers, writes = 3, 8
	for _, stores := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d stores", stores), func(t *testing.T) {
			t.Parallel()
			e := enginetest.SQLite()
			loc := e.Loc(t)
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Minute)
			var wg sync.WaitGroup
			saved := make(chan struct{}) // a write of a store, told to an app that listens
			defer wg.Wait()
			defer stop()
			for range stores {
				be := e.Open(t, loc).Backend()
				for range writers {
					wg.Go(func() {
						for ctx.Err() == nil {
							runs := make([]backend.NewRun, 200)
							for i := range runs {
								runs[i] = planRun()
							}
							if _, err := be.Create(ctx, runs...); err != nil && ctx.Err() == nil {
								t.Errorf("a write of the store: %v", err)
								return
							}
							select {
							case saved <- struct{}{}:
							default:
							}
						}
					})
				}
			}
			app, err := sql.Open("sqlite", loc+"?_pragma=busy_timeout(10000)")
			if err != nil {
				t.Fatal(err)
			}
			defer app.Close()
			var longest time.Duration
			for i := range writes {
				// Not in the rest that the write before met: the stores are at work again.
				for range 3 {
					select {
					case <-saved:
					case <-ctx.Done():
						t.Fatal("the stores write no more")
					}
				}
				q := "INSERT INTO orders DEFAULT VALUES"
				if i == 0 {
					q = "CREATE TABLE orders (id INTEGER PRIMARY KEY)"
				}
				begun := time.Now()
				if _, err := app.ExecContext(ctx, q); err != nil {
					t.Fatalf("write %d of the app, after %v: %v", i, time.Since(begun).Round(time.Millisecond), err)
				}
				longest = max(longest, time.Since(begun))
			}
			t.Logf("the app's longest write took %v", longest.Round(time.Millisecond))
		})
	}
}
