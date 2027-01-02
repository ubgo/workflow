package memory

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// The one lock of the backend is held by a prune and by a claim, so no lease is renewed and
// nothing starts meanwhile. What they do for one run or one key more must not cost another
// walk over all runs. It is seen by time, since nothing in the backend counts its walks and
// a counter for the tests alone would be one more thing in each loop. Each test compares the
// cost with one such walk, and so with the machine it runs on. It takes the shortest of
// several times, and the mean of hundreds of runs or keys, so a slow moment hides nothing
// and makes nothing red: a walk for each would cost 20 times what is allowed.

func walkRun(t *testing.T, b *Backend, ended time.Time) journal.RunID {
	t.Helper()
	nr := backend.NewRun{
		ID: journal.NewRunID(), Flow: "walk", Instance: journal.NewInstanceID(), Input: []byte(`{}`), InputFP: "sha256:x",
		Codec: "json", KeyHash: "sha256", Version: 1,
	}
	if _, err := b.Create(context.Background(), nr); err != nil {
		t.Fatal(err)
	}
	if !ended.IsZero() {
		b.mu.Lock()
		defer b.mu.Unlock()
		st := b.runs[nr.ID]
		st.Status, st.DueAt, st.Ended = journal.RunDone, time.Time{}, ended
	}
	return nr.ID
}

func took(fn func()) time.Duration {
	at := time.Now()
	fn()
	return time.Since(at)
}

func TestPruneWalksAllRunsOnceForAllItDeletes(t *testing.T) {
	const runs, victims = 60_000, 500
	ctx := context.Background()
	b := New()
	for i := range runs {
		ended := time.Now().Add(-time.Hour)
		if i < 4*(victims+1) {
			ended = time.Now().Add(-48 * time.Hour)
		}
		walkRun(t, b, ended)
	}
	prune := func(n int) time.Duration {
		return took(func() {
			if got, err := b.Prune(ctx, backend.PruneRequest{Before: time.Now().Add(-24 * time.Hour), N: n}); err != nil || got != n {
				t.Fatalf("Prune of %d deleted %d, %v", n, got, err)
			}
		})
	}
	walk, one, many := time.Hour, time.Hour, time.Hour
	for range 3 {
		walk = min(walk, took(func() {
			for range 10 {
				if _, err := b.Versions(ctx); err != nil {
					t.Fatal(err)
				}
			}
		})/10)
		one, many = min(one, prune(1)), min(many, prune(victims))
	}
	each := (many - one) / (victims - 1)
	t.Logf("a walk over %d runs takes %v, a Prune of 1 %v, of %d %v", runs, walk, one, victims, many)
	if each > walk/20 {
		t.Errorf("each run that a Prune deletes costs %v, and a walk over all runs %v", each, walk)
	}
}

func TestClaimWalksAllRunsOnceForAllFullKeys(t *testing.T) {
	const ended, keys = 30_000, 300
	ctx := context.Background()
	b := New()
	for range ended {
		walkRun(t, b, time.Now())
	}
	claim := func() time.Duration {
		least := time.Hour
		for range 5 {
			least = min(least, took(func() {
				cs, _, err := b.Claim(ctx, backend.ClaimRequest{
					Node: "n", Max: 1, Lease: time.Minute,
					Flows: map[string]backend.ServedFlow{"walk": {Versions: []backend.ServedVersion{{Version: 1}}}},
				})
				if err != nil || len(cs) != 0 {
					t.Fatalf("a claim took %d runs, %v; want none", len(cs), err)
				}
			}))
		}
		return least
	}
	none := claim()
	for i := range keys {
		key := "customer:" + strconv.Itoa(i)
		if err := b.SetLimit(ctx, key, backend.MaxRuns(0)); err != nil {
			t.Fatal(err)
		}
		id := walkRun(t, b, time.Time{})
		b.mu.Lock()
		b.meta[id].blocked = key // as a refused Admit leaves it
		b.mu.Unlock()
	}
	full := claim()
	each := (full - none) / keys
	t.Logf("with %d ended runs a claim takes %v, and %v with %d full keys", ended, none, full, keys)
	if each > none/20 {
		t.Errorf("each full key costs a claim %v, and a claim without one takes %v", each, none)
	}
}

// Many runs wait for one key, whose cap goes up, and a worker with many free slots takes as
// many of them: each run it takes must not cost a look at all that wait.
func TestClaimLooksOnceAtAllThatWaitForAKey(t *testing.T) {
	const waiting, slots = 20_000, 200
	ctx := context.Background()
	b := New()
	if err := b.SetLimit(ctx, "import", backend.MaxRuns(waiting)); err != nil {
		t.Fatal(err)
	}
	for range waiting {
		id := walkRun(t, b, time.Time{})
		b.mu.Lock()
		b.meta[id].blocked = "import"
		b.mu.Unlock()
	}
	claim := func(n int) time.Duration {
		return took(func() {
			cs, _, err := b.Claim(ctx, backend.ClaimRequest{
				Node: "n", Max: n, Lease: time.Hour,
				Flows: map[string]backend.ServedFlow{"walk": {Versions: []backend.ServedVersion{{Version: 1}}}},
			})
			if err != nil || len(cs) != n {
				t.Fatalf("a claim took %d runs, %v; want %d", len(cs), err, n)
			}
		})
	}
	one, many := time.Hour, time.Hour
	for range 3 {
		one, many = min(one, claim(1)), min(many, claim(slots))
	}
	each := (many - one) / (slots - 1)
	t.Logf("with %d runs that wait a claim of 1 takes %v, of %d %v", waiting, one, slots, many)
	if each > one/10 {
		t.Errorf("each run that a claim takes costs %v, and a claim of one %v", each, one)
	}
}
