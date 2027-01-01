package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// The abilities the shared suite does not cover, since the memory backend has
// none of them: TxBackend here, Notifier in notify_test.go.

// startFamily makes a running child whose parent waits for its end, with calls
// of the backend alone, and returns the child as claimed.
func startFamily(t *testing.T, ctx context.Context, be *sqlstore.Backend) (parent workflow.RunID, kid backend.Claimed) {
	t.Helper()
	pr := planRun()
	if _, err := be.Create(ctx, pr); err != nil {
		t.Fatal(err)
	}
	ps, _, err := be.Claim(ctx, planClaim(1))
	if err != nil || len(ps) != 1 {
		t.Fatalf("claim the parent: %d runs, %v", len(ps), err)
	}
	key := "pay#0"
	if err := be.Put(ctx, pr.ID, ps[0].Lease, journal.Record{Key: key, ID: "pay", Kind: journal.KindCall, Action: "plan", Child: "kid",
		Status: journal.StatusWaiting, Attempt: ps[0].Begun.Attempt}); err != nil {
		t.Fatal(err)
	}
	kr := planRun()
	kr.Key, kr.LibraryKey = "kid", true
	kr.ParentLease, kr.MadeBy = ps[0].Lease, pr.ID
	kr.Parent = &journal.Parent{Run: pr.ID, Address: journal.Address{Instance: ps[0].Begun.Instance, Attempt: ps[0].Begun.Attempt, Key: key}.String()}
	if _, err := be.Create(ctx, kr); err != nil {
		t.Fatal(err)
	}
	if _, err := be.Settle(ctx, ps[0].Lease, journal.Settlement{Run: pr.ID, Status: journal.RunWaiting}); err != nil {
		t.Fatal(err)
	}
	ks, _, err := be.Claim(ctx, planClaim(1))
	if err != nil || len(ks) != 1 || ks[0].Row.ID != kr.ID {
		t.Fatalf("claim the child: %d runs, %v", len(ks), err)
	}
	return pr.ID, ks[0]
}

// TestSettleTx: a settle in the app's transaction
// answers every status it changes, the run's end and its parent woken by it;
// nothing of it is there after a rollback, and all of it is after a commit,
// with the app's own row; a lease that is no longer the run's changes
// nothing.
func TestSettleTx(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		be, db := s.Backend(), s.DB()
		app := e.Table(loc, "app_orders") // under the test's prefix, so it is dropped with it
		if _, err := db.ExecContext(ctx, "CREATE TABLE "+app+" (id INTEGER)"); err != nil {
			t.Fatal(err)
		}
		parent, kid := startFamily(t, ctx, be)
		check := func(what string, wantKid, wantParent workflow.RunStatus, wantRows int) {
			t.Helper()
			for id, want := range map[workflow.RunID]workflow.RunStatus{kid.Row.ID: wantKid, parent: wantParent} {
				if r, err := be.Get(ctx, workflow.RunRef{ID: id}); err != nil || r.Status != want {
					t.Fatalf("%s: run %s is %s (%v), want %s", what, id, r.Status, err, want)
				}
			}
			var n int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+app).Scan(&n); err != nil || n != wantRows {
				t.Fatalf("%s: %d rows of the app (%v), want %d", what, n, err, wantRows)
			}
		}
		settle := func(status workflow.RunStatus, commit bool) ([]journal.Change, error) {
			t.Helper()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO "+app+" (id) VALUES (1)"); err != nil {
				t.Fatal(err)
			}
			cs, serr := be.SettleTx(ctx, tx, kid.Lease, journal.Settlement{Run: kid.Row.ID, Status: status, Output: []byte(`1`), Codec: "json"})
			end := tx.Rollback
			if commit {
				end = tx.Commit
			}
			if err := end(); err != nil {
				t.Fatal(err)
			}
			return cs, serr
		}
		for _, commit := range []bool{false, true} {
			cs, err := settle(journal.RunDone, commit)
			if err != nil {
				t.Fatal(err)
			}
			k, okK := journal.ChangeOf(cs, kid.Row.ID)
			p, okP := journal.ChangeOf(cs, parent)
			if len(cs) != 2 || !okK || !okP || k.Was != journal.RunRunning || k.Status != journal.RunDone || p.Was != journal.RunWaiting || p.Status != journal.RunQueued {
				t.Fatalf("commit %v: the settle answers %+v; want the child running to done and the parent waiting to queued", commit, cs)
			}
			if commit {
				check("committed", journal.RunDone, journal.RunQueued, 1)
			} else {
				check("rolled back", journal.RunRunning, journal.RunWaiting, 0)
			}
		}
		if cs, err := settle(journal.RunFailed, true); !errors.Is(err, journal.ErrLeaseLost) || len(cs) != 0 {
			t.Fatalf("a settle under the lease of a settled pass: %+v, %v; want ErrLeaseLost and no change", cs, err)
		}
		check("after the late settle, whose transaction the app commits", journal.RunDone, journal.RunQueued, 2)
	})
}

// claimsUnderWay counts the claims that have not come back yet.
type claimsUnderWay struct {
	*sqlstore.Backend
	n    atomic.Int64
	told bell
}

func (b *claimsUnderWay) Claim(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	b.n.Add(1)
	b.told.ring()
	defer b.n.Add(-1)
	return b.Backend.Claim(ctx, r)
}

// beside waits until the worker of eng looks for work beside an open transaction.
// On Postgres it has looked. On SQLite its claim is under way: it gets no write lock
// until the transaction ends.
func (b *claimsUnderWay) beside(t *testing.T, ctx context.Context, e enginetest.Engine, eng *engine.Engine) {
	t.Helper()
	if e.Name != "postgres" {
		b.told.until(t, ctx, "a claim to wait beside the transaction", func() bool { return b.n.Load() > 0 })
	} else if err := eng.Idle(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestStartTxAnnouncesNothing: an Observer hears
// nothing of a run started in the app's transaction before the app commits,
// and nothing ever of one rolled back; from the commit on it hears the run's
// own pass, and no created notice. The worker looks for work while the
// transaction is open: on Postgres it finds nothing, on SQLite it waits for the
// file's one write lock.
func TestStartTxAnnouncesNothing(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		var (
			mu    sync.Mutex
			heard = map[workflow.RunID][]workflow.RunStatus{}
			told  bell
		)
		of := func(id workflow.RunID) []workflow.RunStatus {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(heard[id])
		}
		fl := workflow.Define("quiet", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })
		s := e.Open(t, e.Loc(t))
		be := &claimsUnderWay{Backend: s.Backend()}
		eng := engine.New(be, engine.Poll(10*time.Millisecond), engine.Observe(func(o journal.Observed) {
			defer told.ring()
			mu.Lock()
			defer mu.Unlock()
			heard[o.Run] = append(heard[o.Run], o.Status)
		}))
		w := eng.Worker()
		if err := w.Register(fl); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
		// A start of its own is announced: the observer does listen.
		own, err := fl.Start(ctx, eng, "own")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := own.Result(ctx); err != nil {
			t.Fatal(err)
		}
		if got := of(own.Ref().ID); !slices.Contains(got, journal.RunCreated) {
			t.Fatalf("a plain start was heard as %v, want created among them", got)
		}
		start := func(in string, commit bool) workflow.Handle[string] {
			t.Helper()
			tx, err := s.DB().BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			h, err := fl.Start(ctx, eng.Tx(tx), in)
			if err != nil {
				t.Fatal(err)
			}
			be.beside(t, ctx, e, eng)
			if got := of(h.Ref().ID); len(got) != 0 {
				t.Errorf("before the app's commit the observer heard %v of the run", got)
			}
			end := tx.Rollback
			if commit {
				end = tx.Commit
			}
			if err := end(); err != nil {
				t.Fatal(err)
			}
			return h
		}
		gone := start("gone", false)
		kept := start("kept", true)
		if out, err := kept.Result(ctx); err != nil || out != "kept" {
			t.Fatalf("the committed start: %q, %v", out, err)
		}
		told.until(t, ctx, "the committed run's end to be heard", func() bool { return slices.Contains(of(kept.Ref().ID), journal.RunDone) })
		if got := of(kept.Ref().ID); slices.Contains(got, journal.RunCreated) || !slices.Contains(got, journal.RunRunning) {
			t.Errorf("the committed run was heard as %v; want its pass from running on, and no created", got)
		}
		if got := of(gone.Ref().ID); len(got) != 0 {
			t.Errorf("the rolled-back run was heard as %v, want nothing", got)
		}
	})
}

// TestAbilitiesOfTheStore: the store claims each ability it has. The one to notify needs
// a listener, which this store was not given.
func TestAbilitiesOfTheStore(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		be := e.Open(t, e.Loc(t)).Backend()
		for _, c := range []backend.Capability{backend.CapLive, backend.CapMove, backend.CapView, backend.CapQuery, backend.CapNodes,
			backend.CapFlowVersions, backend.CapMoveMatching, backend.CapNeeds, backend.CapLimits, backend.CapPause, backend.CapPrune,
			backend.CapSchedules, backend.CapTx, backend.CapQueue, backend.CapPriority, backend.CapLabels} {
			if !be.Has(c) {
				t.Errorf("the store does not claim %s", c)
			}
		}
		if be.Has(backend.CapNotify) {
			t.Errorf("the store claims %s without a listener", backend.CapNotify)
		}
	})
}

// A start in the app's transaction that is refused for its input names the run
// that holds the key, also one the same transaction made, and the transaction
// goes on.
func TestKeyConflictInTheAppsTransaction(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		s := e.Open(t, e.Loc(t))
		eng := engine.New(s.Backend(), engine.Logger(nil))
		fl := workflow.Define("kc", func(_ workflow.Ctx, in string) (string, error) { return in, nil })
		before, err := fl.Start(t.Context(), eng, "x", workflow.Key("before"))
		if err != nil {
			t.Fatal(err)
		}
		tx, err := s.DB().BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		within, err := fl.Start(t.Context(), eng.Tx(tx), "x", workflow.Key("within"))
		if err != nil {
			t.Fatal(err)
		}
		for key, first := range map[string]workflow.Handle[string]{"before": before, "within": within} {
			h, err := fl.Start(t.Context(), eng.Tx(tx), "other", workflow.Key(key))
			if !errors.Is(err, workflow.ErrKeyConflict) || h.Ref() != first.Ref() {
				t.Errorf("%s: %v, %v; want ErrKeyConflict and %v", key, h.Ref(), err, first.Ref())
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.Info(t.Context(), within.Ref()); err != nil {
			t.Errorf("the run the transaction made: %v", err)
		}
	})
}

// A start whose key is held, by a run that is still to do or by one that is done and
// keeps its key, writes nothing into the app's transaction and leaves it good: it goes
// on with other starts, commits, and what it wrote before and after is there.
func TestAHeldKeyLeavesTheAppsTransactionGood(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		s := e.Open(t, e.Loc(t))
		eng := engine.New(s.Backend(), engine.Logger(nil), engine.Poll(20*time.Millisecond))
		fl := workflow.Define("hk", func(_ workflow.Ctx, in string) (string, error) { return in, nil })
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		first := map[string]workflow.Handle[string]{}
		start := func(host workflow.Host, key, in string) {
			t.Helper()
			h, err := fl.Start(ctx, host, in, workflow.Key(key), workflow.KeepKey())
			if err != nil {
				t.Fatalf("%s: %v", key, err)
			}
			first[key] = h
		}
		start(eng, "done", "x")
		w := eng.Worker()
		if err := w.Register(fl); err != nil {
			t.Fatal(err)
		}
		ended := make(chan error, 1)
		go func() { ended <- w.Start(ctx) }()
		if _, err := first["done"].Result(ctx); err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(w.Drain(ctx), <-ended); err != nil {
			t.Fatal(err)
		}
		start(eng, "queued", "x")

		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		host := eng.Tx(tx)
		start(host, "within", "x")
		n := len(first)
		for _, key := range []string{"done", "queued", "within"} {
			for in, want := range map[string]error{"x": workflow.ErrExists, "another": workflow.ErrKeyConflict} {
				h, err := fl.Start(ctx, host, in, workflow.Key(key), workflow.KeepKey())
				if !errors.Is(err, want) || errors.Is(err, workflow.ErrKeyConflict) != (in != "x") || h.Ref() != first[key].Ref() {
					t.Errorf("%s with %q: %v, %v; want %v and %v", key, in, h.Ref(), err, want, first[key].Ref())
				}
				start(host, "after-"+key+"-"+in, "x")
				n++
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("the commit after refused starts: %v", err)
		}
		for key, h := range first {
			if info, err := eng.Info(ctx, h.Ref()); err != nil || (info.Status == workflow.StatusDone) != (key == "done") {
				t.Errorf("%s: %s, %v", key, info.Status, err)
			}
		}
		page, err := eng.Query(ctx, backend.RunQuery{Flow: "hk"})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Runs) != n || len(first) != n {
			t.Errorf("there are %d runs of %d keys, want %d: a refused start wrote something", len(page.Runs), len(first), n)
		}
	})
}

// TestStartTxNeedsOneConnection: app transactions that hold
// every connection of the pool start runs in them, though the store has never
// read the database's clock: nothing of StartTx uses a second connection.
func TestStartTxNeedsOneConnection(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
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

// TestAFailedSettleTxLeavesNothing: the settle of a child fails at the row of the child,
// or at that of its parent. The app goes on with its transaction and commits: its own row
// is there, and nothing of the settle.
func TestAFailedSettleTxLeavesNothing(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		be, db := s.Backend(), s.DB()
		app, runs := e.Table(loc, "app_orders"), e.Table(loc, "runs")
		exec := func(q string) {
			t.Helper()
			if _, err := db.ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		exec("CREATE TABLE " + app + " (id INTEGER)")
		parent, kid := startFamily(t, ctx, be)
		refuse, allow := "CREATE TRIGGER no_write BEFORE UPDATE ON "+runs+" WHEN OLD.id = '%s' BEGIN SELECT RAISE(ABORT, 'no write'); END", "DROP TRIGGER no_write"
		if e.Name == "postgres" {
			refuse, allow = "ALTER TABLE "+runs+" ADD CONSTRAINT no_write CHECK (id <> '%s') NOT VALID", "ALTER TABLE "+runs+" DROP CONSTRAINT no_write"
		}
		for i, id := range []workflow.RunID{kid.Row.ID, parent} {
			exec(fmt.Sprintf(refuse, id))
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO "+app+" (id) VALUES (1)"); err != nil {
				t.Fatal(err)
			}
			cs, err := be.SettleTx(ctx, tx, kid.Lease, journal.Settlement{Run: kid.Row.ID, Status: journal.RunDone, Output: []byte(`1`), Codec: "json"})
			if err == nil || !strings.Contains(err.Error(), "no_write") && !strings.Contains(err.Error(), "no write") || len(cs) != 0 {
				t.Errorf("setting: the settle answers %v, %v; want the error of the refused row", cs, err)
			}
			if err := tx.Commit(); err != nil {
				t.Errorf("row %d refused: the app's commit: %v", i, err)
			}
			exec(allow)
			var n int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+app).Scan(&n); err != nil || n != i+1 {
				t.Errorf("row %d refused: %d rows of the app, %v; want %d", i, n, err, i+1)
			}
			for id, want := range map[workflow.RunID]workflow.RunStatus{kid.Row.ID: journal.RunRunning, parent: journal.RunWaiting} {
				if r, err := be.Get(ctx, workflow.RunRef{ID: id}); err != nil || r.Status != want {
					t.Errorf("row %d refused: run %s is %s, %v; want %s", i, id, r.Status, err, want)
				}
			}
		}
	})
}

// A start in a transaction of another *sql.DB on the same database, as an app has with settings of
// its own, is there after the commit and never after a rollback.
func TestStartTxOnAnotherHandle(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		loc := e.Loc(t)
		be, other := e.Open(t, loc).Backend(), e.Open(t, loc).DB()
		for _, commits := range []bool{true, false} {
			tx, err := other.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			nr := planRun()
			if _, err := be.StartTx(ctx, tx, nr); err != nil {
				t.Fatal(err)
			}
			end := tx.Rollback
			if commits {
				end = tx.Commit
			}
			if err := end(); err != nil {
				t.Fatal(err)
			}
			if _, err := be.Get(ctx, workflow.RunRef{ID: nr.ID}); (err == nil) != commits {
				t.Errorf("committed %v: %v", commits, err)
			}
		}
	})
}
