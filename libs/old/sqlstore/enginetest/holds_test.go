package enginetest_test

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// holdsRig is a store on a fake clock whose claims are of a worker with the keys a
// test gives it.
type holdsRig struct {
	t   *testing.T
	be  *sqlstore.Backend
	clk *clock.Fake
}

func newHoldsRig(t *testing.T, e enginetest.Engine) *holdsRig {
	clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
	return &holdsRig{t: t, clk: clk, be: e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend()}
}

// start makes a run due now and moves the clock past it.
func (r *holdsRig) start(keyHash string) workflow.RunID {
	r.t.Helper()
	nr := queuedRun("held", keyHash)
	if _, err := r.be.Create(context.Background(), nr); err != nil {
		r.t.Fatal(err)
	}
	r.clk.Advance(time.Millisecond)
	return nr.ID
}

// claims asks for one run after another until there is none, and checks which they
// are.
func (r *holdsRig) claims(what string, holds func(string) bool, want ...workflow.RunID) (last backend.Claimed) {
	r.t.Helper()
	var got []workflow.RunID
	for {
		req := claimOf("held", 1)
		req.Holds = holds
		cs, _, err := r.be.Claim(context.Background(), req)
		if err != nil {
			r.t.Fatal(err)
		}
		if len(cs) == 0 {
			break
		}
		last = cs[0]
		got = append(got, last.Row.ID)
	}
	if !slices.Equal(got, want) {
		r.t.Fatalf("%s claimed %v, want %v", what, got, want)
	}
	return last
}

// giveBack gives the run back for keys the worker lacked.
func (r *holdsRig) giveBack(c backend.Claimed, needs ...string) {
	r.t.Helper()
	if _, err := r.be.Settle(context.Background(), c.Lease, journal.Settlement{Run: c.Row.ID, Abandon: true, NeedsKey: needs}); err != nil {
		r.t.Fatal(err)
	}
}

// keysOf is what a worker answers whose codec has the seal and the hash keys.
func keysOf(t *testing.T, seal, hash []string) func(string) bool {
	t.Helper()
	keys := func(ids []string, plus byte) (out []codec.Key) {
		for _, id := range ids {
			out = append(out, codec.Key{ID: id, Secret: bytes.Repeat([]byte{id[len(id)-1] + plus}, 32)})
		}
		return out
	}
	c, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: keys(seal, 0), Hash: keys(hash, 100)})
	if err != nil {
		t.Fatal(err)
	}
	return c.(journal.KeyHolder).Holds
}

// TestClaimAsksForTheKeysARunNeeds: a run started under the hash key h1 is claimed
// by a worker that has h2 in use and h1 retired. One with h2 alone leaves it, and
// gets the runs behind it. A run given back for a seal key is claimed by a worker
// that has it, and by no other.
func TestClaimAsksForTheKeysARunNeeds(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newHoldsRig(t, e)
		old, fresh := r.start("hmac-sha256/h1"), r.start("hmac-sha256/h2")
		plain := r.start("sha256")
		s1 := []string{"s1"}
		r.claims("a worker with no key", nil, plain)
		r.claims("a worker with h2 alone", keysOf(t, s1, []string{"h2"}), fresh)
		c := r.claims("a worker with h2 and h1", keysOf(t, s1, []string{"h2", "h1"}), old)

		r.giveBack(c, "seal:s2")
		r.clk.Advance(time.Millisecond)
		behind := r.start("hmac-sha256/h1")
		r.claims("a worker without s2", keysOf(t, s1, []string{"h2", "h1"}), behind)
		r.claims("a worker with s2 and not h1", keysOf(t, []string{"s2"}, []string{"h2"}))
		r.claims("a worker with both", keysOf(t, []string{"s2", "s1"}, []string{"h2", "h1"}), old)
	})
}

// TestClaimJudgesNeedsAlikeTwice: a claim judges the needs of a run twice, on the column
// before it locks the row and on the run after. Where the two differ, the run is
// locked at each claim and never taken, and it may hide others. So for needs of
// every shape: the worker that has each line of them takes the run at once, one
// that lacks a line never does, and nobody is asked for an empty need.
func TestClaimJudgesNeedsAlikeTwice(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for name, tc := range map[string]struct{ needs, lines []string }{
			"one":            {[]string{"seal:s1"}, []string{"seal:s1"}},
			"several":        {[]string{"seal:s1", "codec:x", "seal:s0"}, []string{"codec:x", "seal:s0", "seal:s1"}},
			"one twice":      {[]string{"seal:s1", "seal:s1"}, []string{"seal:s1"}},
			"an empty one":   {[]string{"", "seal:s1"}, []string{"seal:s1"}},
			"with two lines": {[]string{"odd\nneed"}, []string{"need", "odd"}},
		} {
			t.Run(name, func(t *testing.T) {
				r := newHoldsRig(t, e)
				id := r.start("sha256")
				r.giveBack(r.claims("the first worker", nil, id), tc.needs...)
				r.clk.Advance(time.Millisecond)
				r.claims("a worker with no key", nil)
				// Lacked reads the column: it has every line of the needs, as the run does
				lacks, err := r.be.Lacked(context.Background(), backend.LackedQuery{Before: r.clk.Now()})
				var column []string
				for _, l := range lacks.Runs {
					column = append(column, l.Need)
				}
				if err != nil || !slices.Equal(column, tc.lines) {
					t.Errorf("the needs column says %q, %v; want %q", column, err, tc.lines)
				}
				but := func(missing string) func(string) bool {
					return func(need string) bool {
						if !slices.Contains(tc.lines, need) {
							t.Errorf("asked for %q, the run needs %q", need, tc.lines)
						}
						return need != missing
					}
				}
				for _, l := range tc.lines {
					r.claims("a worker without "+l, but(l))
				}
				r.claims("a worker with all", but(""), id)
			})
		}
	})
}
