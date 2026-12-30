package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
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

// TestPruneBesideManyChildrenMakesProgress (design 6.9): the first prune
// beside thousands of ended children of a live parent takes the one run it
// may, and marks the children in short transactions of a bounded size, so a
// call that is cut off keeps what it marked and the parent's row is never
// held for long. The parent goes first, and a prune cut off right after it is
// finished by the next, which takes the children.
func TestPruneBesideManyChildrenMakesProgress(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		const n = 2600
		r := newPruneRig(t, e)
		table := runsTable(e, r.loc)
		kid := r.done("", false)
		parent := planRun()
		if _, err := r.be.Create(r.ctx, parent); err != nil {
			t.Fatal(err)
		}
		r.childOf(e, parent.ID, kid)
		cloneRun(t, r.s, table, string(kid), n)
		r.clk.Advance(time.Hour)
		free := r.done("", false)
		r.clk.Advance(time.Hour)
		if got := r.prune(1); got != 1 {
			t.Fatalf("prune took %d runs, want the one with no parent", got)
		}
		if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: free}); err == nil {
			t.Fatal("the run with no parent is still there")
		}
		var marked int
		if err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+table+" WHERE prune_wait = 1").Scan(&marked); err != nil || marked != n+1 {
			t.Fatalf("%d children marked (%v), want %d", marked, err, n+1)
		}
		if e.Name == "postgres" { // a row's xmin is the transaction that wrote it
			var most int
			if err := r.s.DB().QueryRowContext(r.ctx, "SELECT MAX(c) FROM (SELECT COUNT(*) AS c FROM "+table+" WHERE prune_wait = 1 GROUP BY xmin::text) x").Scan(&most); err != nil || most > 1000 {
				t.Fatalf("one transaction marked %d children (%v), want at most 1000", most, err)
			}
		}
		if _, err := r.be.Cancel(r.ctx, parent.ID); err != nil {
			t.Fatal(err)
		}
		r.clk.Advance(time.Hour)
		if got, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), N: 1}); err != nil || got != 1 { // as one cut off right after the parent
			t.Fatalf("a prune of 1 took %d runs (%v)", got, err)
		}
		if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: parent.ID}); err == nil {
			t.Fatal("a child went before its parent")
		}
		left := func() (gone int) {
			if err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+tableName(e, r.loc, "gone")).Scan(&gone); err != nil {
				t.Fatal(err)
			}
			return gone
		}
		if got := left(); got != 1 {
			t.Fatalf("%d pruned runs noted that others wait for, want the parent", got)
		}
		if got := r.prune(10000); got != n+1 {
			t.Fatalf("the next prune took %d runs, want the parent's children, %d", got, n+1)
		}
		if got := left(); got != 0 {
			t.Fatalf("%d notes of pruned runs left, want none", got)
		}
	})
}

// TestPruneOfAnOldKeyIsBounded (design 6.9): a key that named thousands of
// ended runs costs a prune of them, and a Get by the key, no more than runs
// with no such history.
func TestPruneOfAnOldKeyIsBounded(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		prune := func(key string) time.Duration {
			r := newPruneRig(t, e)
			tmpl := r.done(key, false)
			cloneRun(t, r.s, runsTable(e, r.loc), string(tmpl), 20000)
			if key != "" { // cloneRun copies no key
				table := runsTable(e, r.loc)
				if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+table+" SET key_ref = (SELECT key_ref FROM "+table+" WHERE id = "+ph(e, 1)+")", string(tmpl)); err != nil {
					t.Fatal(err)
				}
			}
			r.clk.Advance(time.Hour)
			began := time.Now()
			if got := r.prune(100); got != 100 {
				t.Fatalf("prune took %d runs, want 100", got)
			}
			for range 20 {
				if _, err := r.be.Get(r.ctx, workflow.RunRef{Flow: "pr", Key: key}); err != nil && key != "" {
					t.Fatal(err)
				}
			}
			return time.Since(began)
		}
		plain, keyed := prune(""), prune("sync:tenant-7")
		t.Logf("100 runs pruned and 20 reads: %s with no key, %s of one key's 20,001 runs", plain.Round(time.Millisecond), keyed.Round(time.Millisecond))
		if keyed > 5*plain+time.Second {
			t.Fatalf("pruning 100 runs of one old key took %s, against %s", keyed, plain)
		}
	})
}

// TestMoveMatchingLeavesOthersAlone (design 6.9): a move of the runs that
// saved no call neither moves nor waits for one that did (on Postgres another
// client holds its row).
func TestMoveMatchingLeavesOthersAlone(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		saved := r.create("plan")
		cs := r.claim(1, "plan")
		if err := r.be.Put(r.ctx, saved, cs[0].Lease, journal.Record{Key: "a#0", ID: "a", Kind: journal.KindRun, Status: journal.StatusDone, Attempt: 1}); err != nil {
			t.Fatal(err)
		}
		r.settle(cs[0], journal.Settlement{Status: journal.RunWaiting})
		fresh := r.create("plan")
		if _, err := r.be.Deliver(r.ctx, fresh, journal.Record{ID: "go", DeliveryID: "d1", Output: []byte(`1`), Codec: "json"}); err != nil {
			t.Fatal(err) // a kept signal is no saved call
		}
		if e.Name == "postgres" {
			tx, err := e.Open(t, r.loc).DB().BeginTx(r.ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.ExecContext(r.ctx, "SELECT id FROM "+runsTable(e, r.loc)+" WHERE id = $1 FOR UPDATE", string(saved)); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		defer cancel()
		if n, err := r.be.MoveMatching(ctx, backend.MoveFilter{Flow: "plan", Pin: 1, NoRecords: true}, 2, 10); err != nil || n != 1 {
			t.Fatalf("moved %d runs (%v), want the one with no saved call", n, err)
		}
		for id, want := range map[workflow.RunID]int{saved: 1, fresh: 2} {
			if row, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); err != nil || row.Pin != want {
				t.Errorf("run %s is pinned to %d (%v), want %d", id, row.Pin, err, want)
			}
		}
	})
}

// TestStartTxNeedsOneConnection (design 6.5): app transactions that hold
// every connection of the pool start runs in them, though the store has never
// read the database's clock: nothing of StartTx uses a second connection.
func TestStartTxNeedsOneConnection(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		conns := 1
		if e.Name == "postgres" {
			conns = 3
		}
		s := e.Open(t, e.Loc(t)) // no write yet, so no reading of the clock
		s.DB().SetMaxOpenConns(conns)
		be := s.Backend()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		txs := make([]*sql.Tx, conns)
		for i := range txs {
			tx, err := s.DB().BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			txs[i] = tx
		}
		done := make(chan error, conns)
		for _, tx := range txs {
			go func() {
				_, err := be.StartTx(ctx, tx, planRun())
				done <- errors.Join(err, tx.Commit())
			}()
		}
		for range txs {
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(12 * time.Second):
				t.Fatal("StartTx is blocked past its own deadline")
			}
		}
	})
}

// poolListener holds a connection of db while it listens, as pgnotify does.
type poolListener struct {
	db *sql.DB
	up chan struct{}
}

func (l *poolListener) Pool() *sql.DB { return l.db }

func (l *poolListener) Listen(ctx context.Context, _ string, _ func()) error {
	c, err := l.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	close(l.up)
	<-ctx.Done()
	return nil
}

// TestReserveBesideAListener (Postgres; design 6.5): with the listener on the
// store's own pool of 4 and forty signals waiting on one row, a renewal still
// gets a connection, and so does the first claim of a new node, which records
// the node before it claims.
func TestReserveBesideAListener(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	e := enginetest.Postgres(dsn)
	loc := e.Loc(t)
	l := &poolListener{up: make(chan struct{})}
	s := e.Open(t, loc, sqlstore.WithListener(l))
	l.db = s.DB()
	s.DB().SetMaxOpenConns(4)
	be, other := s.Backend(), e.Open(t, loc).DB()
	lctx, stop := context.WithCancel(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); _ = be.Listen(lctx, func() {}) }()
	defer func() { stop(); <-ended }()
	<-l.up
	held, stuck := planRun(), planRun()
	if _, err := be.Create(ctx, held); err != nil {
		t.Fatal(err)
	}
	got, _, err := be.Claim(ctx, planClaim(1))
	if err != nil || len(got) != 1 {
		t.Fatalf("claim: %d runs, %v", len(got), err)
	}
	if _, err := be.Create(ctx, stuck); err != nil {
		t.Fatal(err)
	}
	tx, err := other.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT id FROM "+runsTable(e, loc)+" WHERE id = $1 FOR UPDATE", string(stuck.ID)); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 40 {
		queued := newQueuedCtx(ctx)
		wg.Go(func() {
			if _, err := be.Deliver(queued, stuck.ID, journal.Record{ID: "go", DeliveryID: "s" + strconv.Itoa(i), Output: []byte(`1`), Codec: "json"}); err != nil {
				t.Errorf("deliver: %v", err)
			}
		})
		<-queued.waits
	}
	until(t, ctx, "the signals to hold what work may hold", func() bool { return s.DB().Stats().InUse >= 2 }) // beside the listener's
	quick, stopQuick := context.WithTimeout(ctx, 5*time.Second)
	defer stopQuick()
	if _, err := be.Renew(quick, held.ID, got[0].Lease, time.Minute); err != nil {
		t.Errorf("a renewal beside a listener and 40 waiting signals: %v", err)
	}
	first := planClaim(1)
	first.Node = "new"
	if _, _, err := be.Claim(quick, first); err != nil {
		t.Errorf("the first claim of a node: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}

// TestEndIsReadAfterTheLock (Postgres; design 6.2): a cancel that waits for
// the run's row stores an end after the wait, so a prune with a cut-off before
// the end committed never takes the run.
func TestEndIsReadAfterTheLock(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	r := newWakeRig(t, enginetest.Postgres(dsn))
	id := r.create("plan")
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(r.ctx, "SELECT id FROM "+runsTable(r.e, r.loc)+" WHERE id = $1 FOR UPDATE", string(id)); err != nil {
		t.Fatal(err)
	}
	cancelled := make(chan error, 1)
	go func() { _, err := r.be.Cancel(r.ctx, id); cancelled <- err }()
	until(t, r.ctx, "the cancel to wait", func() bool {
		var n int
		err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%"+runsTable(r.e, r.loc)+"%'").Scan(&n)
		return err == nil && n > 0
	})
	waits, err := r.be.Now(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	var cut time.Time // later than any time the waiting cancel can have read
	until(t, r.ctx, "the database's clock to move on", func() bool { cut, err = r.be.Now(r.ctx); return err == nil && cut.After(waits) })
	if err := errors.Join(tx.Rollback(), <-cancelled); err != nil {
		t.Fatal(err)
	}
	if row, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); err != nil || row.Ended.Before(cut) {
		t.Fatalf("the run ended at %v (%v), though it was live at %v", row.Ended, err, cut)
	}
}

// TestClaimPassesOverARunWithABadRelative (design 6.4): a run whose dead
// worker left a cancel asked ends at the next claim, and that end changes its
// parent, whose row does not decode. The claim passes over the run and takes
// the healthy one behind it, at once and at every later claim.
func TestClaimPassesOverARunWithABadRelative(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		loc := e.Loc(t)
		clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
		s := e.Open(t, loc, sqlstore.WithClock(clk))
		be := s.Backend()
		parent, kid := startFamily(t, ctx, be)
		if _, err := be.Renew(ctx, kid.Row.ID, kid.Lease, time.Millisecond); err != nil { // its worker dies
			t.Fatal(err)
		}
		if _, err := be.Cancel(ctx, kid.Row.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DB().ExecContext(ctx, "UPDATE "+runsTable(e, loc)+" SET state = "+ph(e, 1)+" WHERE id = "+ph(e, 2), []byte("not json"), string(parent)); err != nil {
			t.Fatal(err)
		}
		for i := range 2 {
			nr := planRun()
			if _, err := be.Create(ctx, nr); err != nil {
				t.Fatal(err)
			}
			clk.Advance(5 * time.Millisecond)
			cs, _, err := be.Claim(ctx, planClaim(10))
			if err != nil || len(cs) != 1 || cs[0].Row.ID != nr.ID {
				t.Fatalf("claim %d beside a run whose parent cannot be read: %d runs, %v; want the healthy one", i+1, len(cs), err)
			}
		}
	})
}
