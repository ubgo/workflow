package backendtest

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/at-most-n-under-concurrent-claims", limitsConcurrent)
	register("limits/backoff-frees-the-slot", limitsBackoffFrees)
	register("limits/default-holds-through-backoff", limitsDefaultHolds)
	register("limits/a-cancelled-run-holds-nothing", limitsCancelled)
	register("limits/maxof-typed-answers", limitsMaxOf)
	register("limits/holding-counts-queued-and-running", limitsHolding)
}

// limiter is the backend's Limiter, or the case is skipped.
func (f *fixture) limiter() backend.Limiter {
	f.t.Helper()
	f.need(backend.CapLimits)
	return f.be.(backend.Limiter)
}

// admit asks for the claimed run's slots under the keys.
func (f *fixture) admit(c backend.Claimed, max map[string]backend.Limit, keys ...journal.LimitKey) bool {
	f.t.Helper()
	ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: keys, Max: max})
	if err != nil {
		f.t.Fatalf("admit %s: %v", c.Row.ID, err)
	}
	return ok
}

// limitsConcurrent: workers claim, admit and finish runs of one key with a
// cap of 2 at once; never more than 2 hold a slot, and every run finishes.
func limitsConcurrent(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	const runs, workers, capN = 30, 6, 2
	key := journal.LimitKey{Key: "tenant:1", Max: capN}
	for range runs {
		f.one("lim")
	}
	const limit = 20 * time.Second
	var holding, peak, done, looks atomic.Int64
	var given, looked broadcast // a run may be there to claim, or none will come any more; and a worker looked for one
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				var cs []backend.Claimed
				if !given.within(f.ctx, limit, func() bool {
					cs, _, _ = f.be.Claim(f.ctx, f.request(fmt.Sprintf("w%d", i), 1, "lim"))
					looks.Add(1)
					looked.tell()
					return len(cs) > 0 || done.Load() >= runs
				}) || len(cs) == 0 {
					return
				}
				c := cs[0]
				ok, _, err := lim.Admit(f.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: []journal.LimitKey{key}})
				if err != nil {
					t.Error(err)
					return
				}
				if !ok { // given back, as the engine does, no try counted
					_, _ = f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Abandon: true})
					given.tell()
					continue
				}
				n := holding.Add(1)
				looked.tell()
				for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
				}
				// long enough for one too many to come, however busy the machine: the
				// workers with no run looked for one, again and again
				from := looks.Load()
				looked.within(f.ctx, limit, func() bool {
					if holding.Load() > capN || looks.Load() >= from+workers {
						return true
					}
					given.tell()
					return false
				})
				holding.Add(-1) // before the settle gives the slot back
				if _, err := f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
					t.Error(err)
					return
				}
				done.Add(1)
				given.tell()
			}
		}()
	}
	wg.Wait()
	if p := peak.Load(); p > capN {
		t.Fatalf("%d runs held a slot of a key capped at %d", p, capN)
	}
	if done.Load() != runs {
		t.Fatalf("%d of %d runs finished", done.Load(), runs)
	}
}

// parkedHolder claims a run of key cap 1, admits it and settles it queued
// for a retry backoff an hour out; then it tries a second run of the key.
func parkedHolder(t *testing.T, h Harness, release bool) (second bool) {
	f := newFixture(t, h)
	key := journal.LimitKey{Key: "account:7", Max: 1, ReleaseWhileWaiting: release}
	a := f.one("bo")
	ca := f.claimOne("bo", a)
	if !f.admit(ca, nil, key) {
		t.Fatal("the first run of an empty key was refused")
	}
	f.settle(ca, journal.Settlement{Status: journal.RunQueued, DueAt: f.clk.Now().Add(time.Hour)})
	b := f.one("bo")
	cb := f.claimOne("bo", b)
	return f.admit(cb, nil, key)
}

// limitsBackoffFrees: warehouse's case: a run under ReleaseWhileWaiting
// that backs off gives its slot to another run of the key.
func limitsBackoffFrees(t *testing.T, h Harness) {
	if !parkedHolder(t, h, true) {
		t.Fatal("a run backing off under ReleaseWhileWaiting kept its slot")
	}
}

// limitsDefaultHolds: by default the run keeps its slot through the backoff.
func limitsDefaultHolds(t *testing.T, h Harness) {
	if parkedHolder(t, h, false) {
		t.Fatal("a run backing off gave its slot back without ReleaseWhileWaiting")
	}
}

// limitsCancelled: a run that holds a slot between two tries is cancelled, and
// one whose worker died is cancelled by the next claim: both let it go.
func limitsCancelled(t *testing.T, h Harness) {
	for _, dead := range []bool{false, true} {
		t.Run(map[bool]string{false: "between tries", true: "its worker died"}[dead], func(t *testing.T) {
			f := newFixture(t, h)
			key := journal.LimitKey{Key: "account:9", Max: 1}
			a := f.one("gone")
			ca := f.claimOne("gone", a)
			if !f.admit(ca, nil, key) {
				t.Fatal("the first run of an empty key was refused")
			}
			if !dead {
				f.settle(ca, journal.Settlement{Status: journal.RunQueued, DueAt: f.clk.Now().Add(time.Hour)})
			}
			if _, err := f.be.Cancel(f.ctx, a); err != nil {
				t.Fatal(err)
			}
			b := f.one("gone")
			if dead {
				f.wait(f.lease + f.lease/4)
			}
			if cb := f.claimOne("gone", b); !f.admit(cb, nil, key) {
				t.Fatal("a cancelled run still holds the only slot")
			}
		})
	}
}

// limitsMaxOf: Admission.Max is written before room is checked: NoLimit
// admits every run, MaxRuns(0) none, and an invalid answer or none on a key's
// first admission takes the LimitKey's maximum.
func limitsMaxOf(t *testing.T, h Harness) {
	cases := []struct {
		name  string
		answr map[string]backend.Limit
		want  int
	}{
		{"no-limit", map[string]backend.Limit{"plan:a": backend.NoLimit}, 4},
		{"max-0", map[string]backend.Limit{"plan:a": backend.MaxRuns(0)}, 0},
		{"no-answer", nil, 2},
		{"invalid-answer", map[string]backend.Limit{"plan:a": backend.MaxRuns(-1)}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, h)
			key := journal.LimitKey{Key: "plan:a", Max: 2}
			admitted := 0
			for range 4 {
				c := f.claimOne("mx", f.one("mx"))
				if f.admit(c, tc.answr, key) {
					admitted++
					continue
				}
				// a refused Admit gave the run back in its own write: the
				// lease is over, and the claim passes the run over
				if _, err := f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunFailed, Now: f.clk.Now()}); !errors.Is(err, journal.ErrLeaseLost) {
					t.Fatalf("settle after a refused Admit: %v, want ErrLeaseLost", err)
				}
			}
			if admitted != tc.want {
				t.Fatalf("%d of 4 runs admitted, want %d", admitted, tc.want)
			}
		})
	}
}

// limitsHolding: Holding counts the queued and running runs that name a
// key; a failed one holds nothing.
func limitsHolding(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "repo:7", Max: 1} // not SkipWhenFull: Create would skip the second start
	for range 2 {
		nr := newRun("hd", "")
		nr.Limits = []journal.LimitKey{key}
		f.create(nr)
	}
	if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != 2 {
		t.Fatalf("two queued runs: Holding %d, %v; want 2", n, err)
	}
	cs := f.claim("n1", 1, "hd")
	if len(cs) != 1 || !f.admit(cs[0], nil, key) {
		t.Fatal("the first run was not admitted")
	}
	f.settle(cs[0], journal.Settlement{Status: journal.RunFailed})
	n, max, err := lim.Holding(f.ctx, key.Key)
	if err != nil || n != 1 {
		t.Fatalf("one queued and one failed run: Holding %d, %v; want 1", n, err)
	}
	if c, capped := max.N(); !max.Valid() || !capped || c != 1 {
		t.Fatalf("the stored cap after the first admission is %v, want MaxRuns(1)", max)
	}
	if n, l, _ := lim.Holding(f.ctx, "never:used"); n != 0 || l.Valid() {
		t.Fatalf("a key never admitted: %d holders, cap valid %v; want 0 and no cap", n, l.Valid())
	}
}
