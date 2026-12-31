package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ubgo/sqlb/pg"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestIdleClaimsShareTheDueRuns: nine workers with one free slot each look at
// the same moment, and nine runs are due. Each gets one: a claim locks no more
// runs than it takes, and looks past the ones the others have. On Postgres they meet for
// sure in the first round: each claim stops in its write until all of them are there.
func TestIdleClaimsShareTheDueRuns(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const workers, rounds = 9, 12
		ctx, loc := limited(t, 2*time.Minute), e.Loc(t)
		var bes []*sqlstore.Backend
		for range workers {
			be := e.Open(t, loc).Backend()
			if _, _, err := be.Claim(ctx, planClaim(0)); err != nil { // its first connection
				t.Fatal(err)
			}
			bes = append(bes, be)
		}
		for round := range rounds {
			for i := range workers {
				nr := planRun()
				nr.Priority = i % 2
				if _, err := bes[0].Create(ctx, nr); err != nil {
					t.Fatal(err)
				}
			}
			var wg sync.WaitGroup
			var over atomic.Int64
			got := make([]int, workers)
			gate, goOn := make(chan struct{}), func() {}
			meet := round == 0 && e.Name == "postgres"
			if meet {
				_, goOn = stopWrites(t, ctx, bes[0].Store().DB(), loc, "BEFORE UPDATE", "WHEN (NEW.status = 'running')")
			}
			for i, be := range bes {
				wg.Go(func() {
					<-gate
					cs, _, err := be.Claim(ctx, planClaim(1))
					if err != nil {
						t.Error(err)
					}
					got[i] = len(cs)
					over.Add(1)
				})
			}
			close(gate)
			if meet {
				db := bes[0].Store().DB()
				until(t, ctx, "every claim to have its run", func() bool {
					n, err := lockWaits(ctx, db, loc)
					return err == nil && n+int(over.Load()) >= workers
				})
				goOn()
			}
			wg.Wait()
			for i, n := range got {
				if n != 1 {
					t.Fatalf("round %d: worker %d claimed %d runs beside %d due ones, want 1", round, i, n, workers)
				}
			}
		}
	})
}

// TestClaimSkipsRunsItCannotOpen: many older runs need a key this worker
// does not hold. A claim must still find the one run it can open behind
// them, never read a fixed number of the oldest rows and come back empty.
func TestClaimSkipsRunsItCannotOpen(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend()
		for range 40 {
			if _, err := be.Create(ctx, queuedRun("needs", "hmac-sha256/other")); err != nil {
				t.Fatal(err)
			}
		}
		clk.Advance(5 * time.Millisecond)
		open := queuedRun("needs", "sha256")
		if _, err := be.Create(ctx, open); err != nil {
			t.Fatal(err)
		}
		cs, _, err := be.Claim(ctx, claimOf("needs", 1))
		if err != nil {
			t.Fatal(err)
		}
		if len(cs) != 1 || cs[0].Row.ID != open.ID {
			t.Fatalf("claimed %d runs, want the one run this worker can open", len(cs))
		}
		withKey := claimOf("needs", 100)
		withKey.Holds = func(need string) bool { return need == "hash:other" }
		cs, _, err = be.Claim(ctx, withKey)
		if err != nil || len(cs) != 40 {
			t.Fatalf("a worker holding the key claimed %d of 40, %v", len(cs), err)
		}
	})
}

// withDefaultIsolation is the DSN with sessions that are repeatable read unless
// they say otherwise.
func withDefaultIsolation(t *testing.T, dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		t.Skip("the test database's address is not a URL") // the error may hold it
	}
	q := u.Query()
	q.Set("default_transaction_isolation", "repeatable read")
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
	return u.String()
}

// inPauseRace is a run of flow "pause" in a queue.
func inPauseRace(queue string) backend.NewRun {
	nr := queuedRun("pause", "sha256")
	nr.Queue = queue
	return nr
}

// claimsOnceUnpaused fails the test unless the n runs of flow "pause" in a paused queue
// are all marked and kept from a claim, and the same claim takes them all after the pause.
// The marks are looked at on their own: a claim reads the pauses too, so it would also
// leave a run that has no mark.
func claimsOnceUnpaused(t *testing.T, r *rig, queue string, n int) {
	t.Helper()
	if got := r.countRuns("paused = 1 AND queue = '" + queue + "'"); got != n {
		t.Fatalf("%d runs of the paused queue %s are marked, want %d", got, queue, n)
	}
	req := claimOf("pause", 10)
	req.Queues = []string{queue}
	if cs, _, err := r.be.Claim(r.ctx, req); err != nil || len(cs) != 0 {
		t.Fatalf("%d runs were claimed from the paused queue %s, %v", len(cs), queue, err)
	}
	if err := r.be.SetPaused(r.ctx, backend.PauseTarget{Queue: queue}, false); err != nil {
		t.Fatal(err)
	}
	if cs, _, err := r.be.Claim(r.ctx, req); err != nil || len(cs) != n {
		t.Fatalf("%d runs were claimed from the queue %s after its pause, %v; want %d", len(cs), queue, err, n)
	}
}

// startWhileMarking starts a run while the pause of its queue marks the runs there are:
// it waits for the row of an older run, and the start waits for nobody.
func startWhileMarking(t *testing.T, r *rig) {
	slow := backend.PauseTarget{Queue: "slow"}
	old := inPauseRace("slow")
	r.add(old)
	held := holdRun(t, r, old.ID)
	paused := make(chan error, 1)
	go func() { paused <- r.be.SetPaused(r.ctx, slow, true) }()
	held.waiter("the pause to wait for the held row", held.pid)
	r.add(inPauseRace("slow"))
	select {
	case err := <-paused:
		t.Fatalf("setting: the pause ended while a run of its queue was held, %v", err)
	default:
	}
	if err := errors.Join(held.tx.Rollback(), <-paused); err != nil {
		t.Fatal(err)
	}
	claimsOnceUnpaused(t, r, "slow", 2)
}

// startBeforePause pauses a queue while the app's transaction has started a run in it and
// is open: the pause waits for it, and marks the run.
func startBeforePause(t *testing.T, r *rig) {
	tx, err := r.s.DB().BeginTx(r.ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	started := heldRun{t: t, r: r, tx: tx}
	defer func() { _ = tx.Rollback() }()
	if _, err := r.be.StartTx(r.ctx, tx, inPauseRace("early")); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(r.ctx, "SELECT pg_backend_pid()").Scan(&started.pid); err != nil {
		t.Fatal(err)
	}
	paused := make(chan error, 1)
	go func() { paused <- r.be.SetPaused(r.ctx, backend.PauseTarget{Queue: "early"}, true) }()
	started.waiter("the pause to wait for the start", started.pid)
	if err := errors.Join(tx.Commit(), <-paused); err != nil {
		t.Fatal(err)
	}
	claimsOnceUnpaused(t, r, "early", 1)
}

// startWaitsForUnpause starts a run while the pause of its queue ends: the unpause has the
// lock of the pause and waits for its row, and the start for the unpause. It must not keep
// the mark of a pause that is over: nothing would take it off again.
func startWaitsForUnpause(t *testing.T, r *rig) {
	late := backend.PauseTarget{Queue: "late"}
	if err := r.be.SetPaused(r.ctx, late, true); err != nil {
		t.Fatal(err)
	}
	held := holdWhere(t, r, "pauses", "queue", late.Queue)
	unpaused, started := make(chan error, 1), make(chan error, 1)
	go func() { unpaused <- r.be.SetPaused(r.ctx, late, false) }()
	unpause := held.waiter("the unpause to wait for the held row", held.pid)
	go func() {
		_, err := r.be.Create(r.ctx, inPauseRace("late"))
		started <- err
	}()
	held.waiter("the start to wait for the unpause", unpause)
	if err := errors.Join(held.tx.Rollback(), <-unpaused, <-started); err != nil {
		t.Fatal(err)
	}
	req := claimOf("pause", 10)
	req.Queues = []string{late.Queue}
	if cs, _, err := r.be.Claim(r.ctx, req); err != nil || len(cs) != 1 {
		t.Fatalf("a claim took %d runs of a queue whose pause is over, %v; want the one started beside its end", len(cs), err)
	}
}

func pauseRacesCreate(t *testing.T, e enginetest.Engine) {
	r := newRig(t, limited(t, 3*time.Minute), e, nil)
	startWhileMarking(t, &r)
	startBeforePause(t, &r)
	startWaitsForUnpause(t, &r)
	b := e.Open(t, r.loc).Backend()
	for round := range 40 {
		q := fmt.Sprintf("q%d", round)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 4 {
			wg.Go(func() {
				<-start
				if _, err := r.be.Create(r.ctx, inPauseRace(q)); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Go(func() {
			<-start
			if err := b.SetPaused(r.ctx, backend.PauseTarget{Queue: q}, true); err != nil {
				t.Error(err)
			}
		})
		close(start)
		wg.Wait()
		claimsOnceUnpaused(t, &r, q, 4)
	}
}

// TestCreatedRunIsDueAtOnce: a run created due now is claimable by the very
// next claim, which reads the database's clock. The store's own estimate of
// that clock must never put the run a little in the future.
func TestCreatedRunIsDueAtOnce(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		be := e.Open(t, e.Loc(t)).Backend()
		for i := range 200 {
			if _, err := be.Create(ctx, queuedRun("due", "sha256")); err != nil {
				t.Fatal(err)
			}
			cs, _, err := be.Claim(ctx, claimOf("due", 1))
			if err != nil {
				t.Fatal(err)
			}
			if len(cs) != 1 {
				t.Fatalf("create %d: the run was not claimable at once", i)
			}
		}
	})
}

// TestVersionZeroStartTakesDefaults: a start that names no version (one
// made without the flow's body) runs on the current version, in that
// version's queue unless it names its own; a version that limits its
// starts with SkipWhenFull refuses such a start, since judging it needs the
// body, unless the library made the start.
func TestVersionZeroStartTakesDefaults(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		be := e.Open(t, e.Loc(t)).Backend()
		req := claimOf("plain", 1)
		req.Flows = map[string]backend.ServedFlow{
			"plain": {Versions: []backend.ServedVersion{{Version: 1, Queue: "slow"}}},
			"skip":  {Versions: []backend.ServedVersion{{Version: 1, SkipWhenFull: true}}},
		}
		if _, _, err := be.Claim(ctx, req); err != nil {
			t.Fatal(err)
		}
		nr := queuedRun("plain", "sha256")
		nr.Version = 0
		if _, err := be.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
		row, err := be.Get(ctx, workflow.RunRef{ID: nr.ID})
		if err != nil {
			t.Fatal(err)
		}
		if row.Version != 1 || row.Queue != "slow" || row.Priority != 0 {
			t.Fatalf("a version 0 start got version %d, queue %q, priority %d; want 1, slow, 0", row.Version, row.Queue, row.Priority)
		}
		own := queuedRun("plain", "sha256")
		own.Version, own.Queue, own.Priority = 0, "fast", 1
		if _, err := be.Create(ctx, own); err != nil {
			t.Fatal(err)
		}
		if row, err = be.Get(ctx, workflow.RunRef{ID: own.ID}); err != nil || row.Queue != "fast" || row.Priority != 1 {
			t.Fatalf("a start naming its own queue and priority got %q, %d (%v)", row.Queue, row.Priority, err)
		}
		skip := queuedRun("skip", "sha256")
		skip.Version = 0
		if _, err := be.Create(ctx, skip); !errors.Is(err, journal.ErrUnsupported) {
			t.Fatalf("a version 0 start of a SkipWhenFull version: %v, want ErrUnsupported", err)
		}
		skip.LibraryKey, skip.Key = true, "lib"
		if _, err := be.Create(ctx, skip); err != nil {
			t.Fatalf("a library start of a SkipWhenFull version: %v", err)
		}
		none := queuedRun("unknown", "sha256")
		none.Version = 0
		if _, err := be.Create(ctx, none); !errors.Is(err, journal.ErrUnsupported) {
			t.Fatalf("a version 0 start of a flow with no current version: %v, want ErrUnsupported", err)
		}
	})
}

// TestAdmitNeedsARunningRun: a claim that finds a dead holder's cancel
// request settles the run cancelled and keeps its token. The old lease must
// not admit it any more, nor bring it back queued.
func TestAdmitNeedsARunningRun(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend()
		nr := queuedRun("adm", "sha256")
		nr.Limits = []journal.LimitKey{{Key: "L", Max: 1}}
		if _, err := be.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
		req := claimOf("adm", 1)
		req.Lease = 200 * time.Millisecond
		cs, _, err := be.Claim(ctx, req)
		if err != nil || len(cs) != 1 {
			t.Fatalf("claim: %d, %v", len(cs), err)
		}
		if _, err := be.Cancel(ctx, nr.ID); err != nil {
			t.Fatal(err)
		}
		clk.Advance(400 * time.Millisecond)
		if _, _, err := be.Claim(ctx, req); err != nil {
			t.Fatal(err)
		}
		_, _, err = be.Admit(ctx, backend.Admission{Run: nr.ID, Lease: cs[0].Lease, Keys: nr.Limits})
		if !errors.Is(err, journal.ErrLeaseLost) {
			t.Fatalf("an admission under the dead holder's lease: %v, want ErrLeaseLost", err)
		}
		row, err := be.Get(ctx, workflow.RunRef{ID: nr.ID})
		if err != nil || row.Status != journal.RunCancelled {
			t.Fatalf("the run is %s (%v), want cancelled", row.Status, err)
		}
	})
}

// TestClaimPassesOverARunWithABadRelative: a run whose dead
// worker left a cancel asked ends at the next claim, and that end changes its
// parent, whose row does not decode. The claim passes over the run and takes
// the healthy one behind it, at once and at every later claim.
func TestClaimPassesOverARunWithABadRelative(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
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
		if _, err := s.DB().ExecContext(ctx, "UPDATE "+e.Table(loc, "runs")+" SET state = "+ph(e, 1)+" WHERE id = "+ph(e, 2), []byte("not json"), string(parent)); err != nil {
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

// TestAClaimReadsNoOtherRunsRecords (Postgres): beside a few runs with long
// histories, the planner takes any list of runs for most of the table of records.
// A claim still reads the records of its own runs alone: not the whole table, nor the
// whole of an index of it.
func TestAClaimReadsNoOtherRunsRecords(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	loc := e.Loc(t)
	s := e.Open(t, loc)
	be, db := s.Backend(), s.DB()
	db.SetMaxOpenConns(1) // the counts below are this connection's
	do := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	records := loc + "records"
	do("INSERT INTO " + records + " (run, rev, data) SELECT 'long-' || r, v, '{}' FROM generate_series(1, 150) r, generate_series(1, 4000) v")
	const claims, each = 3, 100
	for range claims * each {
		nr := planRun()
		nr.Signal = &journal.Record{ID: "s", DeliveryID: "d", Output: []byte(`1`), Codec: "json"}
		if _, err := be.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
	}
	do("ANALYZE " + records)
	entries := func() int64 {
		t.Helper()
		return readCount(t, ctx, db, "pg_stat_user_indexes", "idx_tup_read", records)
	}
	before, entriesBefore := wholeReads(t, ctx, db, records), entries()
	for range claims {
		cs, _, err := be.Claim(ctx, planClaim(each))
		if err != nil || len(cs) != each {
			t.Fatalf("claimed %d runs, %v; want %d", len(cs), err, each)
		}
		for _, c := range cs {
			if c.Row.Records != 1 {
				t.Fatalf("run %s was claimed with %d records, want its signal", c.Row.ID, c.Row.Records)
			}
		}
	}
	if n := wholeReads(t, ctx, db, records) - before; n != 0 {
		t.Errorf("%d claims read the whole table of records %d times", claims, n)
	}
	const most = 20 * claims * each // one walk over an index is 600,000
	if n := entries() - entriesBefore; n < claims*each || n > most {
		t.Errorf("claims of %d runs with a record each read %d index entries of the records, want at least one and at most 20 for each run", claims*each, n)
	}
	wholeReadShows(t, ctx, db, records)
}

// rowWrites notes the bytes of the arguments of each write of run rows.
type rowWrites struct {
	table string
	mu    sync.Mutex
	sizes []int
}

func (w *rowWrites) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.HasPrefix(d.SQL, "UPDATE "+w.table) {
		n := 0
		for _, a := range d.Args {
			if b, ok := a.([]byte); ok {
				n += len(b)
			}
		}
		w.mu.Lock()
		w.sizes = append(w.sizes, n)
		w.mu.Unlock()
	}
	return ctx
}

func (*rowWrites) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TestAClaimWritesLargeRunsInParts (Postgres): a claim writes its rows together,
// but not many large inputs in one statement, which the driver would copy whole.
func TestAClaimWritesLargeRunsInParts(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	loc := e.Loc(t)
	made := e.Open(t, loc)
	w := &rowWrites{table: loc + "runs"}
	s, err := sqlstore.Open(tracedDB(t, w), pg.Dialect{}, sqlstore.WithTablePrefix(loc))
	if err != nil {
		t.Fatal(err)
	}
	const mb = 1 << 20
	claim := func(runs, size int) []int {
		t.Helper()
		for range runs {
			nr := planRun()
			nr.Input = []byte(`"` + strings.Repeat("a", size) + `"`)
			if _, err := made.Backend().Create(ctx, nr); err != nil {
				t.Fatal(err)
			}
		}
		w.sizes = nil
		if cs, _, err := s.Backend().Claim(ctx, planClaim(runs)); err != nil || len(cs) != runs {
			t.Fatalf("claimed %d runs, %v; want %d", len(cs), err, runs)
		}
		return w.sizes
	}
	if sizes := claim(16, 10); len(sizes) != 1 {
		t.Errorf("a claim of 16 small runs wrote its rows in %d statements, want 1", len(sizes))
	}
	if sizes := claim(12, mb); slices.Max(sizes) > 5*mb { // a state holds its input in base64
		t.Errorf("a claim of 12 runs of 1 MB wrote %v bytes in its statements, want about 4 MB at most", sizes)
	}
	if sizes := claim(2, 6*mb); len(sizes) != 2 {
		t.Errorf("a claim of 2 runs of 6 MB wrote %v bytes in its statements, want one for each run", sizes)
	}
}
