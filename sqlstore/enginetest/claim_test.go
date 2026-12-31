package enginetest_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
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
// runs than it takes, and looks past the ones the others have.
func TestIdleClaimsShareTheDueRuns(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		const workers, rounds = 9, 12
		ctx, loc := t.Context(), e.Loc(t)
		var bes []backend.Backend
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
			got := make([]int, workers)
			gate := make(chan struct{})
			for i, be := range bes {
				wg.Go(func() {
					<-gate
					cs, _, err := be.Claim(ctx, planClaim(1))
					if err != nil {
						t.Error(err)
					}
					got[i] = len(cs)
				})
			}
			close(gate)
			wg.Wait()
			for i, n := range got {
				if n != 1 {
					t.Fatalf("round %d: worker %d claimed %d runs beside %d due ones, want 1", round, i, n, workers)
				}
			}
		}
	})
}

// queuedRun is a queued run of flow f on version 1.
func queuedRun(flow, keyHash string) backend.NewRun {
	return backend.NewRun{ID: journal.NewRunID(), Flow: flow, Instance: journal.NewInstanceID(), Input: []byte(`{}`),
		InputFP: "sha256:r", Codec: "json", KeyHash: keyHash, Version: 1}
}

func claimOf(flow string, max int) backend.ClaimRequest {
	return backend.ClaimRequest{Node: "n", Max: max, Lease: time.Minute, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{flow: {Versions: []backend.ServedVersion{{Version: 1}}}}}
}

// TestClaimSkipsRunsItCannotOpen: many older runs need a key this worker
// does not hold. A claim must still find the one run it can open behind
// them, never read a fixed number of the oldest rows and come back empty.
func TestClaimSkipsRunsItCannotOpen(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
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
		withKey.Holds = append(withKey.Holds, "hash:other")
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

func pauseRacesCreate(t *testing.T, e enginetest.Engine) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	loc := e.Loc(t)
	a := e.Open(t, loc).Backend()
	b := e.Open(t, loc).Backend()
	for round := range 40 {
		q := "q" + string(rune('a'+round%26)) + time.Now().Format("150405.000000")
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 4 {
			wg.Go(func() {
				<-start
				nr := queuedRun("pause", "sha256")
				nr.Queue = q
				if _, err := a.Create(ctx, nr); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Go(func() {
			<-start
			if err := b.SetPaused(ctx, backend.PauseTarget{Queue: q}, true); err != nil {
				t.Error(err)
			}
		})
		close(start)
		wg.Wait()
		req := claimOf("pause", 10)
		req.Queues = []string{q}
		cs, _, err := a.Claim(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if len(cs) != 0 {
			t.Fatalf("round %d: %d runs were claimed from a paused queue", round, len(cs))
		}
	}
}

func enginetestDSN(t *testing.T) string {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip(enginetest.EnvPostgres + " is not set")
	}
	return dsn
}

// TestCreatedRunIsDueAtOnce: a run created due now is claimable by the very
// next claim, which reads the database's clock. The store's own estimate of
// that clock must never put the run a little in the future.
func TestCreatedRunIsDueAtOnce(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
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
// version's queue and priority unless it names its own; a version that
// limits its starts with SkipWhenFull refuses such a start, since judging
// it needs the body, unless the library made the start.
func TestVersionZeroStartTakesDefaults(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		be := e.Open(t, e.Loc(t)).Backend()
		req := claimOf("plain", 1)
		req.Flows = map[string]backend.ServedFlow{
			"plain": {Versions: []backend.ServedVersion{{Version: 1, Queue: "slow", Priority: 3}}},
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
		if row.Version != 1 || row.Queue != "slow" || row.Priority != 3 {
			t.Fatalf("a version 0 start got version %d, queue %q, priority %d; want 1, slow, 3", row.Version, row.Queue, row.Priority)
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
	each(t, func(t *testing.T, e enginetest.Engine) {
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

// TestAClaimReadsNoOtherRunsRecords (Postgres): beside a few runs with long
// histories, the planner takes any list of runs for most of the table of records.
// A claim still reads the records of its own runs alone.
func TestAClaimReadsNoOtherRunsRecords(t *testing.T) {
	e := pgOnly(t)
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
	wholeReads := func() (n int64) {
		t.Helper()
		do("SELECT pg_stat_force_next_flush()")
		do("SELECT pg_stat_clear_snapshot()")
		if err := db.QueryRowContext(ctx, "SELECT seq_scan FROM pg_stat_user_tables WHERE relname = $1", records).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := wholeReads()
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
	if n := wholeReads() - before; n != 0 {
		t.Errorf("%d claims read the whole table of records %d times", claims, n)
	}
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
	e := pgOnly(t)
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
