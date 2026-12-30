package enginetest_test

import (
	"context"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestRenewalTakesTheNextWrite: a lease renewal that waits for SQLite's one
// write lock is the next write when the lock is free, whoever else waits.
// SQLite itself has no queue for the lock, so a renewal used to lose it to
// other writes again and again and miss its fence: the pass was stopped, the
// run claimed again, and the fifth time its call was lost the run failed as
// abandoned though no worker had crashed (TestInvariants, "run lost: ... is
// failed").
//
// One write holds the lock (it is stopped at its reading of the clock,
// inside its transaction) while twenty others and then a renewal queue up;
// the clock moves a millisecond per reading, so the times the writes stored
// say in which order they ran.
func TestRenewalTakesTheNextWrite(t *testing.T) {
	ctx := context.Background()
	e := enginetest.SQLite()
	c := &stopClock{at: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	be := e.Open(t, e.Loc(t), sqlstore.WithClock(c)).Backend()
	create := func(ctx context.Context) workflow.RunID {
		id := journal.NewRunID()
		if _, err := be.Create(ctx, backend.NewRun{ID: id, Flow: "wq", Instance: journal.NewInstanceID(), Input: []byte(`{}`),
			InputFP: "sha256:wq", Codec: "json", KeyHash: "sha256", Version: 1}); err != nil {
			t.Error(err)
		}
		return id
	}
	row := func(id workflow.RunID) backend.RunRow {
		r, err := be.Get(ctx, workflow.RunRef{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	create(ctx)
	got, _, err := be.Claim(ctx, backend.ClaimRequest{Node: "n1", Max: 1, Lease: time.Hour, Holds: []string{"codec:json"}, LiveWithin: time.Hour,
		Flows: map[string]backend.ServedFlow{"wq": {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(got) != 1 {
		t.Fatalf("claim: %d runs, %v", len(got), err)
	}
	held := got[0]
	const (
		rounds = 5
		others = 20
	)
	for round := range rounds {
		inside, release := c.stopNext()
		var wg sync.WaitGroup
		wg.Go(func() { create(ctx) })
		<-inside // it holds the write lock
		ids := make([]workflow.RunID, others)
		for i := range ids {
			queued := newQueuedCtx(ctx)
			wg.Go(func() { ids[i] = create(queued) })
			<-queued.waits
		}
		queued := newQueuedCtx(ctx)
		wg.Go(func() {
			if _, err := be.Renew(queued, held.Row.ID, held.Lease, time.Hour); err != nil {
				t.Errorf("renew: %v", err)
			}
		})
		<-queued.waits
		release()
		wg.Wait()
		renewed := row(held.Row.ID).LeaseEnd.Add(-time.Hour)
		before := 0
		for _, id := range ids {
			if row(id).Created.Before(renewed) {
				before++
			}
		}
		if before > 0 {
			t.Errorf("round %d: %d of %d other writes ran before the waiting renewal", round, before, others)
		}
	}
}

// TestRenewalPassesAFullPool (Postgres; design 6.5): signals to one run wait
// on its row, which another client holds, and there are many more of them
// than the pool has connections. A renewal and a claim of other runs still
// get a connection at once: work never holds the whole pool.
func TestRenewalPassesAFullPool(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	const pool, signals = 4, 40
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	e := enginetest.Postgres(dsn)
	loc := e.Loc(t)
	s := e.Open(t, loc)
	s.DB().SetMaxOpenConns(pool)
	other := e.Open(t, loc).DB() // another client, with a pool of its own
	be := s.Backend()
	cs, err := be.Create(ctx, planRun(), planRun())
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := be.Claim(ctx, planClaim(1))
	if err != nil || len(got) != 1 {
		t.Fatalf("claim: %d runs, %v", len(got), err)
	}
	held := got[0]
	stuck := cs[0].ID
	if stuck == held.Row.ID {
		stuck = cs[1].ID
	}
	tx, err := other.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT id FROM "+runsTable(e, loc)+" WHERE id = $1 FOR UPDATE", string(stuck)); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range signals {
		wg.Go(func() {
			sig := journal.Record{ID: "go", DeliveryID: "s" + strconv.Itoa(i), Output: []byte(`1`), Codec: "json"}
			if _, err := be.Deliver(ctx, stuck, sig); err != nil {
				t.Errorf("deliver %d: %v", i, err)
			}
		})
	}
	until(t, ctx, "the signals that got a connection to wait on the row", func() bool {
		var n int
		err := other.QueryRowContext(ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%"+runsTable(e, loc)+"%'").Scan(&n)
		return err == nil && n >= pool-2 // all that work may hold
	})
	quick, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	if _, err := be.Renew(quick, held.Row.ID, held.Lease, time.Minute); err != nil {
		t.Errorf("a renewal behind %d waiting signals: %v", signals, err)
	}
	if _, _, err := be.Claim(quick, planClaim(1)); err != nil {
		t.Errorf("a claim behind %d waiting signals: %v", signals, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}

// queuedCtx says when its Done was first asked for. A write asks when it waits
// for its turn, and not before: it stands in the queue then, or was let in.
type queuedCtx struct {
	context.Context
	once  sync.Once
	waits chan struct{}
}

func newQueuedCtx(ctx context.Context) *queuedCtx {
	return &queuedCtx{Context: ctx, waits: make(chan struct{})}
}

func (c *queuedCtx) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waits) })
	return c.Context.Done()
}

// stopClock moves one millisecond per reading. stopNext makes the next
// reading wait until release, and closes inside when it does.
type stopClock struct {
	mu              sync.Mutex
	at              time.Time
	inside, release chan struct{}
}

func (c *stopClock) stopNext() (inside <-chan struct{}, release func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inside, c.release = make(chan struct{}), make(chan struct{})
	r := c.release
	return c.inside, func() { close(r) }
}

func (c *stopClock) Now() time.Time {
	c.mu.Lock()
	inside, release := c.inside, c.release
	c.inside, c.release = nil, nil
	c.mu.Unlock()
	if inside != nil {
		close(inside)
		<-release
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(time.Millisecond)
	return c.at
}

func (c *stopClock) NewTimer(d time.Duration) clock.Timer { return clock.Real{}.NewTimer(d) }
