package enginetest_test

import (
	"bufio"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/lib/ratelimit"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

var bucketT0 = time.Date(2026, 3, 29, 1, 30, 0, 0, time.UTC)

// TestBucketsLeak is lib/ratelimit's MemoryBuckets case on the SQL store:
// the same takes, observes and waits, to the nanosecond, by the store's own
// clock (here a fake one through WithClock).
func TestBucketsLeak(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		fk := clock.NewFake(bucketT0)
		m := e.Open(t, e.Loc(t), sqlstore.WithClock(fk)).Buckets()
		const capacity, leak = 2, 1
		for i, want := range []time.Duration{0, 0, time.Second} {
			if w, err := m.Take(ctx, "shop", capacity, leak, 1); err != nil || w != want {
				t.Fatalf("take %d: wait %v, err %v; want %v", i, w, err, want)
			}
		}
		if w, _ := m.Take(ctx, "other", capacity, leak, 1); w != 0 {
			t.Fatalf("another key waits %v: keys share a bucket", w)
		}
		fk.Advance(500 * time.Millisecond)
		if w, _ := m.Take(ctx, "shop", capacity, leak, 1); w != 500*time.Millisecond {
			t.Fatalf("half drained: wait %v, want 500ms", w)
		}
		fk.Advance(500 * time.Millisecond)
		if w, _ := m.Take(ctx, "shop", capacity, leak, 1); w != 0 {
			t.Fatalf("drained by one: wait %v, want 0", w)
		}
		if err := m.Observe(ctx, "shop", capacity, leak, 9); err != nil {
			t.Fatal(err)
		}
		if w, _ := m.Take(ctx, "shop", capacity, leak, 1); w != time.Second {
			t.Fatalf("after the upstream reported a full bucket: wait %v, want 1s", w)
		}
		if err := m.Observe(ctx, "shop", capacity, leak, -3); err != nil {
			t.Fatal(err)
		}
		if w, _ := m.Take(ctx, "shop", capacity, leak, 1); w != time.Second {
			t.Fatalf("a lower reading freed what is promised: wait %v, want 1s", w)
		}
		fk.Advance(1500 * time.Millisecond) // the level is 0.5: under the capacity it is promised as much
		if err := m.Observe(ctx, "shop", capacity, leak, 0); err != nil {
			t.Fatal(err)
		}
		if w, _ := m.Take(ctx, "shop", capacity, leak, 2); w != 500*time.Millisecond {
			t.Fatalf("a lower reading freed a slot under the capacity: wait %v, want 500ms", w)
		}
		fk.Advance(500 * time.Millisecond)
		if w, _ := m.Take(ctx, "shop", capacity, leak, 2); w != 0 {
			t.Fatalf("drained: wait %v, want 0", w)
		}
	})
}

// TestBucketsReserve is MemoryBuckets' Reserve case: every reservation is
// added, past the capacity too, and gets the next slot.
func TestBucketsReserve(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		fk := clock.NewFake(bucketT0)
		m := e.Open(t, e.Loc(t), sqlstore.WithClock(fk)).Buckets()
		const capacity, leak = 2, 1
		for i, want := range []time.Duration{0, 0, time.Second, 2 * time.Second, 3 * time.Second} {
			if w, err := m.Reserve(ctx, "q", capacity, leak, 1); err != nil || w != want {
				t.Fatalf("reserve %d: wait %v, err %v; want %v", i, w, err, want)
			}
		}
		// A Take finds the level the reservations left: full for 4 seconds.
		if w, _ := m.Take(ctx, "q", capacity, leak, 1); w != 4*time.Second {
			t.Fatalf("a take behind three reservations past capacity: wait %v, want 4s", w)
		}
		fk.Advance(4 * time.Second)
		if w, _ := m.Reserve(ctx, "q", capacity, leak, 1); w != 0 {
			t.Fatalf("after the queue drained: wait %v, want 0", w)
		}
		if _, err := m.Reserve(ctx, "q", 0, leak, 1); err == nil {
			t.Fatal("a reserve on a bucket of capacity 0 was accepted")
		}
	})
}

const (
	envReserveChild = "WFTEST_RESERVE_CHILD"
	envReserveLoc   = "WFTEST_RESERVE_LOC"
	envReserveDB    = "WFTEST_RESERVE_DB"
	childReady      = "ready"
	reservePerChild = 100
	reserveChildren = 4
)

// TestBucketsReserveAcrossProcesses: four processes reserve one key at once,
// 100 each, on a bucket of 50 that leaks one a second, by one fixed clock. None
// begins before all of them have opened the store. Each reservation is a slot
// of one queue, so the 400 waits are exactly 0 fifty times and then 1s, 2s, ...
// 350s, once each: a lost reservation leaves a gap, a doubled one repeats a
// wait.
func TestBucketsReserveAcrossProcesses(t *testing.T) {
	if os.Getenv(envReserveChild) != "" {
		reserveChild(t)
		return
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		e.Open(t, loc) // migrated once, before the children race
		var (
			mu    sync.Mutex
			waits []time.Duration
			wg    sync.WaitGroup
			ready sync.WaitGroup // the children that have not opened their store yet
		)
		ready.Add(reserveChildren)
		for c := range reserveChildren {
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBucketsReserveAcrossProcesses$", "-test.count=1")
			cmd.Env = append(os.Environ(), envReserveChild+"=1", envReserveLoc+"="+loc, envReserveDB+"="+e.Name)
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			begin, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			cmd.Stderr = os.Stderr
			wg.Add(1)
			go func() {
				defer wg.Done()
				isReady := sync.OnceFunc(ready.Done)
				defer isReady() // one that failed keeps no other waiting
				if err := cmd.Start(); err != nil {
					t.Error(err)
					return
				}
				sc := bufio.NewScanner(out)
				for sc.Scan() {
					if sc.Text() == childReady {
						isReady()
						ready.Wait()
						_ = begin.Close() // the child reads to this end
					}
					if v, ok := strings.CutPrefix(sc.Text(), "wait "); ok {
						d, err := time.ParseDuration(v)
						if err != nil {
							t.Error(err)
							continue
						}
						mu.Lock()
						waits = append(waits, d)
						mu.Unlock()
					}
				}
				if err := errors.Join(sc.Err(), cmd.Wait()); err != nil {
					t.Errorf("child %d: %v", c, err)
				}
			}()
		}
		wg.Wait()
		if t.Failed() {
			return
		}
		const capacity = 50
		want := make([]time.Duration, 0, reserveChildren*reservePerChild)
		for i := range reserveChildren * reservePerChild {
			want = append(want, time.Duration(max(i+1-capacity, 0))*time.Second)
		}
		slices.Sort(waits)
		if !slices.Equal(waits, want) {
			t.Fatalf("%d waits from %d processes are not one queue: got %v", len(waits), reserveChildren, waits)
		}
	})
}

// reserveChild is one process of TestBucketsReserveAcrossProcesses.
func reserveChild(t *testing.T) {
	loc := os.Getenv(envReserveLoc)
	fixed := sqlstore.WithClock(clock.NewFake(bucketT0))
	var (
		s   *sqlstore.Store
		err error
	)
	if os.Getenv(envReserveDB) == "postgres" {
		s, err = enginetest.OpenPostgres(os.Getenv(enginetest.EnvPostgres), loc, fixed)
	} else {
		s, err = enginetest.OpenSQLite(loc, fixed)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.DB().Close() }()
	b := s.Buckets()
	ctx := context.Background()
	if err := s.DB().PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	fmt.Println(childReady)
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil { // until the parent has all of them
		t.Fatal(err)
	}
	var lines []string
	for range reservePerChild {
		w, err := b.Reserve(ctx, "k", 50, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, "wait "+w.String())
	}
	fmt.Println(strings.Join(lines, "\n"))
}

// TestBucketsShared: 200 takes at once from four stores on one database
// fit a bucket of 50 exactly 50 times.
func TestBucketsShared(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		loc := e.Loc(t)
		fixed := sqlstore.WithClock(clock.NewFake(bucketT0)) // nothing leaks while they race
		first := e.Open(t, loc, fixed).Buckets()
		stores := []*sqlstore.Buckets{first, e.Open(t, loc, fixed).Buckets(), e.Open(t, loc, fixed).Buckets(), e.Open(t, loc, fixed).Buckets()}
		var got atomic.Int32
		var wg sync.WaitGroup
		for i := range 200 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				w, err := stores[i%len(stores)].Take(ctx, "k", 50, 1, 1)
				if err != nil {
					t.Error(err)
					return
				}
				if w == 0 {
					got.Add(1)
				}
			}()
		}
		wg.Wait()
		if got.Load() != 50 {
			t.Fatalf("%d of 200 calls fit a bucket of 50", got.Load())
		}
	})
}

// sqlBuckets is the adapter sqlstore.Buckets names: a ratelimit.BucketStore.
type sqlBuckets struct{ b *sqlstore.Buckets }

func (s sqlBuckets) Take(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
	return s.b.Take(ctx, key, spec.Capacity, spec.LeakPerSecond, cost)
}

func (s sqlBuckets) Reserve(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
	return s.b.Reserve(ctx, key, spec.Capacity, spec.LeakPerSecond, cost)
}

func (s sqlBuckets) Observe(ctx context.Context, key string, spec ratelimit.BucketSpec, level float64, _ time.Time) error {
	return s.b.Observe(ctx, key, spec.Capacity, spec.LeakPerSecond, level)
}

// TestTakeRefusesWhatNeverFits: a cost above the capacity is an error of both stores,
// since no wait makes room for it, and adds nothing. A Reserve may go past it.
func TestTakeRefusesWhatNeverFits(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		fk := clock.NewFake(bucketT0)
		sql := sqlBuckets{e.Open(t, e.Loc(t), sqlstore.WithClock(fk)).Buckets()}
		spec := ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1}
		for _, s := range []struct {
			name  string
			store ratelimit.BucketStore
			want  error
		}{{"memory", &ratelimit.MemoryBuckets{}, workflow.ErrMisuse}, {"sql", sql, sqlstore.ErrInvalid}} {
			if w, err := s.store.Take(ctx, "k", spec, 2.5, fk.Now()); !errors.Is(err, s.want) || w != 0 {
				t.Errorf("%s: a cost of 2.5 in a bucket of 2: wait %v, %v; want %v", s.name, w, err, s.want)
			}
			if w, err := s.store.Take(ctx, "k", spec, 2, fk.Now()); err != nil || w != 0 {
				t.Errorf("%s: the whole bucket after that: wait %v, %v; want none", s.name, w, err)
			}
			if w, err := s.store.Reserve(ctx, "k", spec, 2.5, fk.Now()); err != nil || w != 2500*time.Millisecond {
				t.Errorf("%s: a reservation past the capacity: wait %v, %v; want 2.5s", s.name, w, err)
			}
		}
	})
}

// TestBucketsRefuseACostThatIsNone: a cost below zero would free what others have taken,
// and an infinite one would never leak away. Both stores refuse them, and one that is not
// a number, as a cost and as a level, and the level stays as it was.
func TestBucketsRefuseACostThatIsNone(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		fk := clock.NewFake(bucketT0)
		sql := sqlBuckets{e.Open(t, e.Loc(t), sqlstore.WithClock(fk)).Buckets()}
		spec := ratelimit.BucketSpec{Capacity: 10, LeakPerSecond: 1}
		for _, s := range []struct {
			name  string
			store ratelimit.BucketStore
			want  error
		}{{"memory", &ratelimit.MemoryBuckets{}, workflow.ErrMisuse}, {"sql", sql, sqlstore.ErrInvalid}} {
			if _, err := s.store.Reserve(ctx, "k", spec, 12, fk.Now()); err != nil {
				t.Fatal(err)
			}
			for _, cost := range []float64{-1, -1000, math.Inf(1), math.Inf(-1), math.NaN()} {
				if w, err := s.store.Take(ctx, "k", spec, cost, fk.Now()); !errors.Is(err, s.want) || w != 0 {
					t.Errorf("%s: Take of %v: wait %v, %v; want %v", s.name, cost, w, err, s.want)
				}
				if w, err := s.store.Reserve(ctx, "k", spec, cost, fk.Now()); !errors.Is(err, s.want) || w != 0 {
					t.Errorf("%s: Reserve of %v: wait %v, %v; want %v", s.name, cost, w, err, s.want)
				}
			}
			if err := s.store.Observe(ctx, "k", spec, math.NaN(), fk.Now()); !errors.Is(err, s.want) {
				t.Errorf("%s: Observe of a level that is not a number: %v; want %v", s.name, err, s.want)
			}
			if w, err := s.store.Take(ctx, "k", spec, 1, fk.Now()); err != nil || w != 3*time.Second {
				t.Errorf("%s: one more unit after that: wait %v, %v; want 3s, for the 2 that were over and itself", s.name, w, err)
			}
		}
	})
}

// TestBucketStoresAgree holds MemoryBuckets and the SQL store to one rule:
// the same random takes, reservations, readings and steps of the clock get
// the same waits from both.
func TestBucketStoresAgree(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		fk := clock.NewFake(bucketT0)
		var mem, db ratelimit.BucketStore = &ratelimit.MemoryBuckets{}, sqlBuckets{e.Open(t, e.Loc(t), sqlstore.WithClock(fk)).Buckets()}
		spec := ratelimit.BucketSpec{Capacity: 10, LeakPerSecond: 2}
		seed := rand.Uint64()
		r := rand.New(rand.NewPCG(seed, 0))
		for i := range 400 {
			key, now, n := []string{"a", "b"}[r.IntN(2)], fk.Now(), float64(r.IntN(9))/2
			var a, b time.Duration
			var errA, errB error
			op := []string{"take", "reserve", "observe", "advance"}[r.IntN(4)]
			switch op {
			case "take":
				a, errA = mem.Take(ctx, key, spec, n, now)
				b, errB = db.Take(ctx, key, spec, n, now)
			case "reserve":
				a, errA = mem.Reserve(ctx, key, spec, n, now)
				b, errB = db.Reserve(ctx, key, spec, n, now)
			case "observe":
				n = float64(r.IntN(16)) - 2 // below 0 and above the capacity too
				errA, errB = mem.Observe(ctx, key, spec, n, now), db.Observe(ctx, key, spec, n, now)
			case "advance":
				fk.Advance(time.Duration(r.IntN(3000)) * time.Millisecond)
			}
			if errA != nil || errB != nil {
				t.Fatalf("seed %d, step %d, %s: %v, %v", seed, i, op, errA, errB)
			}
			if a != b {
				t.Fatalf("seed %d, step %d, %s of %v on %s: the memory store says %v, the SQL store %v", seed, i, op, n, key, a, b)
			}
		}
	})
}

// TestPruneDeletesEmptyBuckets: a prune deletes the rows of buckets that have drained, by
// the store's clock, however many, and whatever number of runs it is given. One that still holds something
// stays, and so does its wait. A key whose row is gone begins anew.
func TestPruneDeletesEmptyBuckets(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		fk := clock.NewFake(bucketT0)
		r := newRig(t, limited(t, 2*time.Minute), e, fk)
		b, table := r.s.Buckets(), e.Table(r.loc, "buckets")
		for i := range 5 {
			if _, err := b.Take(r.ctx, fmt.Sprintf("shop %d", i), 2, 1, 1); err != nil {
				t.Fatal(err)
			}
		}
		full := func() {
			t.Helper()
			if w, err := b.Take(r.ctx, "slow", 1, 0.0001, 1); err != nil || w < time.Hour/2 { // 10,000 s to drain
				t.Fatalf("the slow bucket waits %v, %v; want most of the time it drains in", w, err)
			}
		}
		if _, err := b.Take(r.ctx, "slow", 1, 0.0001, 1); err != nil {
			t.Fatal(err)
		}
		prune := func(n, left int) {
			t.Helper()
			if got, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: fk.Now(), N: n}); err != nil || got != 0 {
				t.Fatalf("the prune answers %d runs, %v; want 0, there are none", got, err)
			}
			if got := r.count("SELECT COUNT(*) FROM " + table); got != left {
				t.Fatalf("%d buckets are left, want %d", got, left)
			}
		}
		prune(10, 6)
		fk.Advance(time.Hour)
		prune(2, 1)
		full()
		if w, err := b.Take(r.ctx, "shop 1", 2, 1, 2); err != nil || w != 0 {
			t.Fatalf("a key whose row is gone waits %v, %v; want an empty bucket", w, err)
		}
		fk.Advance(4 * time.Hour)
		prune(10, 0)

		// The read takes its few from the index, however many buckets are in use: by the real
		// clock, which the watched store reads.
		q := "INSERT INTO " + table + " (key_hash, bkey, level, at, empty_by) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5000) " +
			"SELECT 'k' || i, 'k', 1, 1, " + fmt.Sprint(time.Now().Add(time.Hour).UnixNano()) + " + i FROM n"
		for _, q := range []string{q, "ANALYZE " + table} {
			if _, err := r.s.DB().ExecContext(r.ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		var sent []sentQuery
		be := watchedStore(t, e, r.s, r.loc, &faults{seen: func(q string, args []driver.NamedValue) {
			if strings.HasPrefix(q, "SELECT key_hash FROM") && strings.Contains(q, "empty_by") {
				vals := make([]any, len(args))
				for i, a := range args {
					vals[i] = a.Value
				}
				sent = append(sent, sentQuery{strings.TrimSuffix(q, " FOR UPDATE SKIP LOCKED"), vals})
			}
		}})
		if _, err := be.Prune(r.ctx, backend.PruneRequest{Before: fk.Now(), N: 10}); err != nil || len(sent) != 1 {
			t.Fatalf("setting: %d reads of empty buckets, %v; want 1", len(sent), err)
		}
		if n := r.count("SELECT COUNT(*) FROM " + table); n != 5000 {
			t.Errorf("%d buckets are left, want the 5000 in use", n)
		}
		if bad, all := badPlan(t, e, r.s.DB(), table, "", sent[0]); bad != "" {
			t.Errorf("%q in the plan of\n%s\n%s", bad, sent[0].q, all)
		}
	})
}

// TestBucketsRefuseAKeyThatIsNoText: Postgres keeps neither a zero byte nor bytes that are
// not UTF-8, so every store refuses such a key.
func TestBucketsRefuseAKeyThatIsNoText(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := t.Context()
		sql := sqlBuckets{e.Open(t, e.Loc(t)).Buckets()}
		spec := ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1}
		for _, key := range []string{"tenant\x00eu", "tenant\xff"} {
			for _, s := range []struct {
				name  string
				store ratelimit.BucketStore
				want  error
			}{{"memory", &ratelimit.MemoryBuckets{}, workflow.ErrMisuse}, {"sql", sql, sqlstore.ErrInvalid}} {
				_, take := s.store.Take(ctx, key, spec, 1, bucketT0)
				_, reserve := s.store.Reserve(ctx, key, spec, 1, bucketT0)
				for what, err := range map[string]error{"Take": take, "Reserve": reserve, "Observe": s.store.Observe(ctx, key, spec, 1, bucketT0)} {
					if !errors.Is(err, s.want) {
						t.Errorf("%s: %s with key %q: %v, want %v", s.name, what, key, err, s.want)
					}
				}
			}
		}
	})
}

// TestAPruneLeavesNoDrainedBuckets calls Prune as a round of a worker does, 500 runs at
// a time and not again once fewer were deleted: no drained bucket waits for the next round.
func TestAPruneLeavesNoDrainedBuckets(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		fk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		r := newRig(t, limited(t, 2*time.Minute), e, fk)
		table := e.Table(r.loc, "buckets")
		q := "INSERT INTO " + table + " (key_hash, bkey, level, at, empty_by) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000) " +
			"SELECT 'k' || i, 'k' || i, 1, 1, " + fmt.Sprint(fk.Now().Add(-time.Hour).UnixNano()) + " FROM n"
		if _, err := r.s.DB().ExecContext(r.ctx, q); err != nil {
			t.Fatal(err)
		}
		if n := r.count("SELECT COUNT(*) FROM " + table); n != 2000 {
			t.Fatalf("setting: %d buckets, want 2000", n)
		}
		const chunk, chunks = 500, 20
		for range chunks {
			n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: fk.Now(), N: chunk})
			if err != nil {
				t.Fatal(err)
			}
			if n < chunk {
				break
			}
		}
		if n := r.count("SELECT COUNT(*) FROM " + table); n != 0 {
			t.Errorf("%d drained buckets are left after a round; the next one is 5 minutes later", n)
		}
	})
}
