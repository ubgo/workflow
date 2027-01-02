package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
)

// The test binary stands in for the program that is started to be killed.
func TestMain(m *testing.M) {
	if os.Getenv(dieEnv) != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

// TestOutput holds the program to output.txt, whose parts the page shows. The
// restart and the SIGKILL of the page are in it.
func TestOutput(t *testing.T) {
	var got bytes.Buffer
	if err := run(t.Context(), &got); err != nil {
		t.Fatal(err, "\n", &got)
	}
	b, err := os.ReadFile("output.txt")
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	for line := range strings.Lines(string(b)) {
		if !strings.HasPrefix(line, "# snippet:") {
			want.WriteString(line)
		}
	}
	if got.String() != want.String() {
		t.Fatalf("got:\n%s\nwant:\n%s", &got, &want)
	}
}

// slow is an action a test holds in its hand: each run of it says so on began,
// and ends when free is closed or its ctx does.
type slow struct {
	began chan string // the call's key
	free  chan struct{}
}

func newSlow() *slow { return &slow{began: make(chan string, 8), free: make(chan struct{})} }

func (*slow) Name() string { return "slow" }

func (s *slow) Run(ctx context.Context, _ string) (string, error) {
	key, _ := workflow.CallKey(ctx)
	s.began <- key
	select {
	case <-s.free:
		return "done", nil
	case <-ctx.Done():
		return "", context.Cause(ctx)
	}
}

func (s *slow) flow() workflow.Flow[string, string] {
	return workflow.Define("slow", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "slow", s, in) })
}

// worker makes a worker of a new engine, as another process has one.
func worker(t *testing.T, be backend.Backend, def workflow.Definition, opts ...engine.Option) (*engine.Engine, *engine.Worker) {
	t.Helper()
	eng := engine.New(be, append([]engine.Option{engine.Logger(nil)}, opts...)...)
	w := eng.Worker()
	if err := w.Register(def); err != nil {
		t.Fatal(err)
	}
	return eng, w
}

// begin starts w for the length of the test.
func begin(t *testing.T, w *engine.Worker) {
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() { defer close(ended); _ = w.Start(ctx) }()
	t.Cleanup(func() { stop(); <-ended })
}

func must[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func file(t *testing.T, path string) *sqlstore.Store {
	s := must[*sqlstore.Store](t)(openSQLite(path))
	t.Cleanup(func() { _ = s.DB().Close() })
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return s
}

// A clean stop lets the call that runs finish: nothing runs twice.
func TestACleanStopFinishesTheCall(t *testing.T) {
	be, s := memory.New(), newSlow()
	eng, w := worker(t, be, s.flow())
	run := must[workflow.Handle[string]](t)(s.flow().Start(t.Context(), eng, "x"))
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- serve(ctx, w) }()
	<-s.began
	quick := workflow.Define("quick", func(_ workflow.Ctx, in string) (string, error) { return in, nil })
	other, free := worker(t, memory.New(), quick)
	idle := make(chan error, 1)
	later, stopLater := context.WithCancel(t.Context())
	defer stopLater()
	go func() { idle <- serve(later, free) }()
	must[string](t)(must[workflow.Handle[string]](t)(quick.Start(t.Context(), other, "x")).Result(t.Context()))
	stop()
	stopLater()
	<-idle        // a worker with nothing to do, stopped after it, has made the whole of its stop
	for range 3 { // and so have three more, from their start on
		_, free := worker(t, memory.New(), quick)
		over, cancel := context.WithCancel(t.Context())
		cancel()
		_ = serve(over, free)
	}
	select {
	case err := <-ended:
		t.Fatal("it did not wait for the call:", err)
	default:
	}
	close(s.free)
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	if info := must[workflow.RunInfo](t)(run.Info(t.Context())); info.Status != workflow.StatusDone || len(s.began) != 0 {
		t.Fatalf("%s, %d more calls", info.Status, len(s.began))
	}
}

// A stop that does not wait cuts the call. The run is free at once, not after
// the lease, and the next worker makes the call again under the same key.
func TestACutCallRunsAgain(t *testing.T) {
	for _, how := range []string{"ctx", "drain"} {
		clk := clock.NewFake(monday) // so no lease ends in this test
		be, s := memory.New(memory.WithClock(clk)), newSlow()
		eng, w := worker(t, be, s.flow())
		run := must[workflow.Handle[string]](t)(s.flow().Start(t.Context(), eng, "x"))
		ctx, stop := context.WithCancel(t.Context())
		ended := make(chan error, 1)
		go func() { ended <- w.Start(ctx) }()
		first := <-s.began
		if how == "drain" {
			short, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			if err := w.Drain(short); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			cancel()
		}
		stop()
		<-ended
		_, second := worker(t, be, s.flow())
		begin(t, second)
		if again := <-s.began; again != first {
			t.Fatalf("%s: the key was %s, then %s", how, first, again)
		}
		close(s.free)
		if out, err := run.Result(t.Context()); err != nil || out != "done" {
			t.Fatal(out, err)
		}
	}
}

// cutOff is the backend as a worker sees it whose network breaks: once off is
// set, it can neither renew a lease nor take a run.
type cutOff struct {
	*memory.Backend
	off *atomic.Bool
}

var errNetwork = errors.New("no network")

func (c cutOff) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if c.off.Load() {
		return false, errNetwork
	}
	return c.Backend.Renew(ctx, run, l, d)
}

func (c cutOff) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if c.off.Load() {
		return nil, nil, errNetwork
	}
	return c.Backend.Claim(ctx, req)
}

// A worker that is alive and cut off from its store stops its call before
// another one may take the run.
func TestACutOffWorkerStopsFirst(t *testing.T) {
	clk := clock.NewFake(monday)
	be, s := memory.New(memory.WithClock(clk)), newSlow()
	stopped := make(chan struct{}, 1)
	fl := workflow.Define("cut", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "slow", func(ctx context.Context) (string, error) {
			out, err := s.Run(ctx, in)
			if err != nil {
				stopped <- struct{}{}
			}
			return out, err
		})
	})
	var off atomic.Bool
	eng, w := worker(t, cutOff{be, &off}, fl, engine.Clock(clk))
	run := must[workflow.Handle[string]](t)(fl.Start(t.Context(), eng, "x"))
	begin(t, w)
	<-s.began
	off.Store(true)
	other, second := worker(t, be, fl, engine.Clock(clk))
	begin(t, second)
	clk.Advance(26 * time.Second) // the lease is 30 seconds
	select {
	case <-stopped:
	case <-time.After(20 * time.Second):
		t.Fatal("the call was not stopped before the lease ended")
	}
	if err := second.Idle(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(s.began) != 0 {
		t.Fatal("the run was taken before the lease ended")
	}
	clk.Advance(5 * time.Second)
	<-s.began
	close(s.free)
	if out, err := fl.Attach(other, run.Ref()).Result(t.Context()); err != nil || out != "done" {
		t.Fatal(out, err)
	}
}

// Two workers on one file share the runs and the ticks, each once.
func TestTwoWorkersOnOneFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shop.db")
	var mu sync.Mutex
	did := map[string]int{}
	fl := workflow.Define("count", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "count", func(ctx context.Context) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			did[in]++
			return in, nil
		})
	})
	ticked := make(chan struct{}, 100)
	tick := workflow.Define("tick", func(ctx workflow.Ctx, in string) (string, error) { ticked <- struct{}{}; return "", nil })
	var eng *engine.Engine
	for range 2 {
		var w *engine.Worker
		eng, w = worker(t, file(t, path).Backend(), fl, engine.Poll(20*time.Millisecond))
		if err := errors.Join(w.Register(tick), w.Schedule(workflow.Schedule(tick, "often", cron.Spec{Expr: "@every 1s"}, ""))); err != nil {
			t.Fatal(err)
		}
		begin(t, w)
	}
	for i := range 20 {
		if _, err := must[workflow.Handle[string]](t)(fl.Start(t.Context(), eng, fmt.Sprint(i))).Result(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for n, late := 0, time.After(time.Minute); n < 3; n++ {
		select {
		case <-ticked:
		case <-late:
			t.Fatalf("%d ticks in a minute", n)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for in, n := range did {
		if n != 1 {
			t.Errorf("run %s was done %d times", in, n)
		}
	}
	page := must[backend.RunPage](t)(eng.Query(t.Context(), backend.RunQuery{Flow: "tick"}))
	seen := map[time.Time]bool{}
	for _, r := range page.Runs {
		if seen[r.Tick] {
			t.Errorf("the tick %s fired twice", r.Tick)
		}
		seen[r.Tick] = true
	}
	if len(did) != 20 || len(seen) < 2 {
		t.Fatalf("%d runs, %d ticks", len(did), len(seen))
	}
}

// What the page says of keys, of a ref by key and of a repeated delivery.
func TestKeys(t *testing.T) {
	ctx := t.Context()
	twice := workflow.Define("twice", func(ctx workflow.Ctx, in string) (string, error) {
		a, err := workflow.Wait(ctx, "one", Packed)
		if err != nil {
			return "", err
		}
		b, err := workflow.Wait(ctx, "two", Packed)
		return a + b, err
	}, workflow.Accepts(Packed))
	eng, w := worker(t, memory.New(), twice)
	begin(t, w)
	send := func(ref workflow.RunRef, v string, opts ...workflow.SendOption) error {
		return workflow.Send(ctx, eng, ref, Packed, v, opts...)
	}
	for _, kept := range []bool{false, true} {
		opts := []workflow.StartOption{workflow.Key(fmt.Sprint("k-", kept))}
		if kept {
			opts = append(opts, workflow.KeepKey())
		}
		first := must[workflow.Handle[string]](t)(twice.Start(ctx, eng, "x", opts...))
		byKey := workflow.RunRef{Flow: "twice", Key: fmt.Sprint("k-", kept)}
		to := byKey
		if !kept { // a later run may hold this key, so it names no run to send to or to cancel; a look by it does
			if err := send(byKey, "a"); !errors.Is(err, workflow.ErrMisuse) {
				t.Fatal(err)
			}
			if err := eng.Cancel(ctx, byKey); !errors.Is(err, workflow.ErrMisuse) {
				t.Fatal(err)
			}
			to = must[workflow.RunInfo](t)(eng.Info(ctx, byKey)).Ref
		}
		if err := errors.Join(send(to, "a", workflow.DeliveryID("1")), send(to, "a", workflow.DeliveryID("1")), send(to, "b")); err != nil {
			t.Fatal(err)
		}
		if out, err := first.Result(ctx); err != nil || out != "ab" {
			t.Fatal(out, err)
		}
		if err := send(to, "late"); !errors.Is(err, workflow.ErrRunEnded) {
			t.Fatal(err)
		}
		second, err := twice.Start(ctx, eng, "x", opts...)
		if errors.Is(err, workflow.ErrExists) != kept || (second.Ref() == first.Ref()) != kept {
			t.Fatalf("kept %v: %v, %v after %v", kept, err, second.Ref(), first.Ref())
		}
	}
	if !errors.Is(workflow.ErrKeyConflict, workflow.ErrExists) {
		t.Error("the page says a conflict matches ErrExists too")
	}
}

// Nothing makes the tables but Migrate: without them a worker does not start.
func TestNoTablesNoWorker(t *testing.T) {
	s := must[*sqlstore.Store](t)(openSQLite(filepath.Join(t.TempDir(), "new.db")))
	defer s.DB().Close()
	eng, w := worker(t, s.Backend(), Fulfil)
	if _, err := Fulfil.Start(t.Context(), eng, Order{ID: "1"}); err == nil {
		t.Fatal("a run was kept with no table")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := w.Start(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("the worker started with no table:", err)
	}
	for range 2 {
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Fulfil.Start(t.Context(), eng, Order{ID: "1"}); err != nil {
		t.Fatal(err)
	}
}

// A start in the app's own transaction is there only when that commits.
func TestStartInATransaction(t *testing.T) {
	s := file(t, filepath.Join(t.TempDir(), "tx.db"))
	eng := engine.New(s.Backend())
	for _, commit := range []bool{false, true} {
		tx := must[*sql.Tx](t)(s.DB().BeginTx(t.Context(), nil))
		run := must[workflow.Handle[string]](t)(Fulfil.Start(t.Context(), eng.Tx(tx), Order{ID: "1"}))
		end := tx.Rollback
		if commit {
			end = tx.Commit
		}
		if err := end(); err != nil {
			t.Fatal(err)
		}
		if _, err := run.Info(t.Context()); (err == nil) != commit || (err != nil && !errors.Is(err, workflow.ErrNotFound)) {
			t.Fatalf("commit %v: %v", commit, err)
		}
	}
}

// Who takes a run: the queue and the flow both have to fit. A worker with no
// Queues takes every queue.
func TestWhoTakesARun(t *testing.T) {
	ctx := t.Context()
	fl := workflow.Define("job", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })
	eng := engine.New(memory.New())
	plain, all := eng.Worker(engine.Queues("")), eng.Worker()
	if err := errors.Join(plain.Register(fl), all.Register(fl)); err != nil {
		t.Fatal(err)
	}
	begin(t, plain)
	a := must[workflow.Handle[string]](t)(fl.Start(ctx, eng, "a"))
	b := must[workflow.Handle[string]](t)(fl.Start(ctx, eng, "b", workflow.Queue("photos")))
	if _, err := a.Result(ctx); err != nil {
		t.Fatal(err)
	}
	if err := plain.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	if info := must[workflow.RunInfo](t)(b.Info(ctx)); info.Status != workflow.StatusQueued {
		t.Fatal(info.Status)
	}
	begin(t, all)
	if _, err := b.Result(ctx); err != nil {
		t.Fatal(err)
	}
}

// A run that waits keeps its slot, unless the limit says otherwise.
func TestAWaitingRunKeepsItsSlot(t *testing.T) {
	ctx := t.Context()
	for _, release := range []bool{false, true} {
		var opts []workflow.LimitOption
		if release {
			opts = append(opts, workflow.ReleaseWhileWaiting())
		}
		fl := workflow.Define("hold", func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Wait(ctx, "packed", Packed)
		}, workflow.Accepts(Packed)).LimitBy(1, func(string) string { return "one" }, opts...)
		eng, w := worker(t, memory.New(), fl)
		begin(t, w)
		waiting := 0
		for range 2 {
			run := must[workflow.Handle[string]](t)(fl.Start(ctx, eng, ""))
			if err := eng.Idle(ctx); err != nil {
				t.Fatal(err)
			}
			if must[workflow.RunInfo](t)(run.Info(ctx)).Status == workflow.StatusWaiting {
				waiting++
			}
		}
		if want := map[bool]int{false: 1, true: 2}[release]; waiting != want {
			t.Errorf("release %v: %d runs wait, want %d", release, waiting, want)
		}
	}
}

// A schedule that was changed in code without a higher Revision stops the
// worker from starting.
func TestAChangedScheduleNeedsARevision(t *testing.T) {
	be := memory.New()
	for i, c := range []struct {
		expr string
		rev  int
		ok   bool
	}{{"0 2 * * *", 1, true}, {"0 3 * * *", 1, false}, {"0 3 * * *", 2, true}} {
		_, w := worker(t, be, Report)
		if err := w.Schedule(workflow.Schedule(Report, "nightly", cron.Spec{Expr: c.expr}, "acme", workflow.Revision(c.rev))); err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithTimeout(t.Context(), 30*time.Millisecond)
		if err := w.Start(ctx); errors.Is(err, context.DeadlineExceeded) != c.ok {
			t.Errorf("start %d: %v", i, err)
		}
		stop()
	}
}

// startOnce gives the run that is there, and never one with another input for it.
func TestStartOnce(t *testing.T) {
	eng := engine.New(memory.New())
	order := Order{ID: "45", Buyer: "alice", Euros: 90}
	first, err := startOnce(t.Context(), eng, order)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := startOnce(t.Context(), eng, order); err != nil || again.Ref() != first.Ref() {
		t.Errorf("asked again: %v, %v, want %v", again.Ref(), err, first.Ref())
	}
	order.Euros = 95
	if _, err := startOnce(t.Context(), eng, order); !errors.Is(err, workflow.ErrKeyConflict) {
		t.Errorf("another order under the key: %v, want ErrKeyConflict", err)
	}
}

// TestAppWriteTriesAgain: a write that the busy file refused runs again from its start, and
// is saved once. One that fails for a reason of its own does not run again.
func TestAppWriteTriesAgain(t *testing.T) {
	ctx := t.Context()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "shop.db")+"?_pragma=busy_timeout(1)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, "CREATE TABLE orders (id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	other, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Rollback()
	if _, err := other.ExecContext(ctx, "INSERT INTO orders VALUES (1)"); err != nil { // it has the write lock now
		t.Fatal(err)
	}
	tries := 0
	err = appWrite(ctx, db, func(tx *sql.Tx) error {
		if tries++; tries == 2 {
			if err := other.Rollback(); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, "INSERT INTO orders VALUES (2)")
		return err
	})
	var n int
	if rerr := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM orders").Scan(&n); err != nil || rerr != nil || tries != 2 || n != 1 {
		t.Fatalf("%d tries, %v; %d rows, %v; want 2 tries and 1 row", tries, err, n, rerr)
	}
	own := errors.New("sold out")
	tries = 0
	if err := appWrite(ctx, db, func(*sql.Tx) error { tries++; return own }); !errors.Is(err, own) || tries != 1 {
		t.Fatalf("%v after %d tries, want its own error after one", err, tries)
	}
}
