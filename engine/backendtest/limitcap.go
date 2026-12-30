package backendtest

import (
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/a-cap-says-where-it-came-from", limitsCapSource)
	register("limits/set-limit-frees-the-waiters", limitsSet)
	register("create/skip-when-full-reads-the-stored-cap", createSkipStored)
}

// limitsCapSource: a LimitBy maximum is the code's, so a later admission's
// replaces an earlier one's, up or down: a release that changes LimitBy(1) to
// LimitBy(5) means it. A cap that SetLimit or a MaxOf answer stored is the
// operator's or the app's, and no LimitBy maximum changes it.
func limitsCapSource(t *testing.T, h Harness) {
	type step struct {
		set    *backend.Limit // SetLimit first
		max    int            // the LimitBy maximum of this admission
		answer *backend.Limit // and its MaxOf answer
		want   bool
	}
	one, two := backend.MaxRuns(1), backend.MaxRuns(2)
	for _, tc := range []struct {
		name  string
		steps []step
	}{
		{"LimitBy raised", []step{{max: 1, want: true}, {max: 1}, {max: 3, want: true}, {max: 3, want: true}, {max: 3}}},
		{"LimitBy lowered", []step{{max: 3, want: true}, {max: 3, want: true}, {max: 2}, {max: 3, want: true}}},
		{"SetLimit stays", []step{{set: &one, max: 5, want: true}, {max: 5}}},
		{"SetLimit after LimitBy stays", []step{{max: 5, want: true}, {set: &one, max: 5}, {max: 9}}},
		{"a MaxOf answer stays", []step{{max: 5, answer: &one, want: true}, {max: 5}, {max: 5, answer: &two, want: true}, {max: 9}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, h)
			lim := f.limiter()
			for i, s := range tc.steps {
				if s.set != nil {
					f.no("set limit", lim.SetLimit(f.ctx, "k", *s.set))
				}
				var answers map[string]backend.Limit
				if s.answer != nil {
					answers = map[string]backend.Limit{"k": *s.answer}
				}
				// a flow of its own, so the claim takes this run and no waiter
				flow := "cap" + string(rune('a'+i))
				c := f.claimOne(flow, f.one(flow))
				if got := f.admit(c, answers, journal.LimitKey{Key: "k", Max: s.max}); got != s.want {
					t.Fatalf("admission %d, under LimitBy(%d): %v, want %v", i+1, s.max, got, s.want)
				}
			}
		})
	}
}

// limitsSet: SetLimit takes effect at once: MaxRuns(0) admits nothing, and a cap
// raised lets the claim take the runs that wait for the key.
func limitsSet(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "tenant:9", Max: 5}
	f.no("set limit", lim.SetLimit(f.ctx, key.Key, backend.MaxRuns(0)))
	if _, l, err := lim.Holding(f.ctx, key.Key); err != nil || !l.Valid() || l != backend.MaxRuns(0) {
		t.Fatalf("the stored cap is %+v (%v), want MaxRuns(0)", l, err)
	}
	id := f.one("ls")
	if f.admit(f.claimOne("ls", id), nil, key) {
		t.Fatal("a run was admitted under MaxRuns(0)")
	}
	if cs := f.claim("n1", 10, "ls"); len(cs) != 0 {
		t.Fatal("claim took a run that waits for a key at MaxRuns(0)")
	}
	for _, l := range []backend.Limit{backend.MaxRuns(1), backend.NoLimit} {
		f.no("set limit", lim.SetLimit(f.ctx, key.Key, l))
		if !f.admit(f.claimOne("ls", id), nil, key) {
			t.Fatalf("a run was refused after its key's cap was set to %+v", l)
		}
		id = f.one("ls")
		if l == backend.MaxRuns(1) && f.admit(f.claimOne("ls", id), nil, key) {
			t.Fatal("a second run was admitted under MaxRuns(1)")
		}
	}
}

// createSkipStored: a start that skips when full is judged by the stored cap,
// else by its LimitBy maximum, and after its key: a start whose key names a
// run finds that run, however full the limit is.
func createSkipStored(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	start := func(key string) (backend.Created, error) {
		nr := newRun("ss", key)
		nr.Limits = []journal.LimitKey{{Key: "repo:7", Max: 1, SkipWhenFull: true}}
		return f.createOne(nr)
	}
	first, err := start("a")
	f.no("the first start", err)
	_, err = start("b")
	f.is("a start under a full LimitBy maximum", err, workflow.ErrSkipped)
	if c, err := start("a"); err != nil || c.ID != first.ID || !c.Existing {
		t.Fatalf("a start whose key names a run, under a full limit: %+v, %v; want run %s", c, err, first.ID)
	}
	f.no("set limit", lim.SetLimit(f.ctx, "repo:7", backend.MaxRuns(2)))
	_, err = start("b")
	f.no("a start under a stored cap of 2", err)
	_, err = start("c")
	f.is("a start over a stored cap of 2", err, workflow.ErrSkipped)
}
