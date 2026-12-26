package enginetest

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore"
)

// quietRounds is how many leader campaigns TestStartLogsNoRefusedInsert
// waits for after every client started: each one is an insert of the
// leader row that every campaign after the first finds already there.
const quietRounds = 10

// quietLease is the leader lease of that test's clients; a node campaigns
// every third of it, so the campaigns come quickly.
const quietLease = 300 * time.Millisecond

// TestStartLogsNoRefusedInsert: three clients start at once on one
// database, with a workflow that keeps a lock row (an admission policy)
// and with leader election, and campaign for a while. Every one of them
// ensures the same lock row and the same leader row; none of those inserts
// may reach the database as a statement the database refuses, because a
// database server logs every refused statement as an error (Postgres:
// "duplicate key value violates unique constraint"), and a normal start of
// several nodes must leave its log clean. A refused insert would reach the
// client's error classifier as a unique violation, so the test counts those.
func TestStartLogsNoRefusedInsert(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			db, prefix := e.open(t)
			var refused atomic.Int64
			count := sqlstore.WithErrorClassifier(func(err error) sqlstore.ErrorClass {
				class := sqlstore.DefaultErrorClassifier(err)
				if class.UniqueViolation {
					refused.Add(1)
					t.Logf("refused: %v", err)
				}
				return class
			})
			wf := workflow.Workflow{Name: "admitted", Concurrency: &workflow.Concurrency{MaxRuns: 1},
				Steps: []workflow.Step{{Name: "a", Run: func(context.Context, []byte) ([]byte, error) { return nil, nil }}}}
			newClient(t, e, db, prefix) // migrates, so the three below only start
			clients := make([]*sqlstore.Client, 3)
			for i := range clients {
				clients[i] = newClient(t, e, db, prefix, count,
					sqlstore.WithLeaderElection("node-"+string(rune('a'+i)), sqlstore.LeaderLease(quietLease)))
			}
			var wg sync.WaitGroup
			for _, c := range clients {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := c.Register(wf); err != nil {
						t.Error(err)
						return
					}
					ctx, cancel := context.WithCancel(context.Background())
					t.Cleanup(cancel)
					if err := c.Start(ctx); err != nil {
						t.Error(err)
					}
				}()
			}
			wg.Wait()
			waitFor(t, 10*time.Second, "one client to lead", func() bool {
				for _, c := range clients {
					if c.IsLeader() {
						return true
					}
				}
				return false
			})
			time.Sleep(quietRounds * quietLease / 3)
			if n := refused.Load(); n != 0 {
				t.Fatalf("%d inserts were refused by the database as duplicates during start and campaigns; want none", n)
			}
		})
	}
}
