package engine_test

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// overlapping runs two passes of one run in one process at once: pass A
// loses its lease while its body keeps running, and pass B claims the run
// and finishes it. Each pass id gets exactly one end (A's lease lost, B's
// settled), every record and hook call names its own pass, and no pass id is
// or holds a lease token.
func overlapping(t *testing.T) {
	t.Parallel()
	const lease = 30 * time.Second
	r := newFakeRig(t)
	ns := &notices{}
	var mu sync.Mutex
	var tokens []string // of every lease the backend handed out
	be := &hooked{Backend: r.be, claim: func(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
		cs, changes, err := r.be.Claim(ctx, q)
		mu.Lock()
		defer mu.Unlock()
		for _, c := range cs {
			tokens = append(tokens, c.Lease.Token)
		}
		return cs, changes, err
	}}
	r.eng = r.engineOn(be, engine.Lease(lease), engine.Observe(ns.observe), engine.Hook(ns.hooks()))
	var tries atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	fl := workflow.Define("overlap", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "slow", func(context.Context) (out, error) {
			if tries.Add(1) == 1 {
				close(entered)
				hold(t, release) // A's body ignores its ctx: it runs on after the lease is lost
			}
			return out{N: 1}, nil
		})
	})
	r.worker(r.eng, defs(fl), engine.Slots(2))
	if _, err := fl.Start(r.ctx, r.eng, in{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-r.ctx.Done():
		t.Fatal("pass A never ran its call")
	}
	r.fk.Advance(lease + time.Second) // A fences itself; the store's lease ends
	r.eventually("pass B settled the run while A still runs", func() bool {
		r.fk.Advance(10 * time.Millisecond) // the poll that claims it again
		return ns.ended(passEnd{journal.PassSettled, journal.RunDone})
	})
	close(release)
	ns.saw(r, passEnd{left: journal.PassLeaseLost})
	r.idle(r.eng)
	a, b := passesOf(t, ns)
	ends := ns.byPass(t)
	if ends[a] != (passEnd{left: journal.PassLeaseLost}) || ends[b] != (passEnd{journal.PassSettled, journal.RunDone}) {
		t.Fatalf("ends A %s %+v, B %s %+v: want A lease lost, B settled done", a, ends[a], b, ends[b])
	}
	hooksOf(t, ns, a, b)
	mu.Lock()
	defer mu.Unlock()
	noToken(t, tokens, a, b)
}

// passesOf returns the ids of the one run's two passes in the order they
// started, and checks that each sent a record under its own id.
func passesOf(t *testing.T, ns *notices) (a, b string) {
	t.Helper()
	runs := map[workflow.RunID]bool{}
	var ids []string
	records := map[string]int{}
	for _, o := range ns.all() {
		runs[o.Run] = true
		switch {
		case o.Status == journal.RunRunning:
			ids = append(ids, o.Pass)
		case o.Status == "" && o.Left == "":
			records[o.Pass]++
		}
	}
	if len(runs) != 1 {
		t.Fatalf("%d runs seen, want 1", len(runs))
	}
	if len(ids) != 2 || ids[0] == ids[1] || ids[0] == "" {
		t.Fatalf("pass ids %q, want two different ones", ids)
	}
	for _, id := range ids {
		if records[id] == 0 {
			t.Errorf("pass %s sent no record under its own id (records by pass: %v)", id, records)
		}
	}
	return ids[0], ids[1]
}

// hooksOf checks that A's try and B's try of the call each named their own
// pass, in a Before and an After.
func hooksOf(t *testing.T, ns *notices, a, b string) {
	t.Helper()
	ns.mu.Lock()
	defer ns.mu.Unlock()
	by := map[string]int{}
	for _, c := range ns.calls {
		by[c.Pass]++
	}
	if by[a] != 2 || by[b] != 2 || len(by) != 2 {
		t.Fatalf("hook calls by pass %v, want a Before and an After for A (%s) and for B (%s)", by, a, b)
	}
}

// noToken checks that no pass id is a lease token or holds one: the token
// fences writes and is never shown. memory's tokens are short counters, so
// "holds" is checked only for tokens long enough not to match by chance.
func noToken(t *testing.T, tokens []string, ids ...string) {
	t.Helper()
	if len(tokens) < len(ids) {
		t.Fatalf("%d leases seen for %d passes", len(tokens), len(ids))
	}
	for _, id := range ids {
		for _, tok := range tokens {
			bare := strings.TrimPrefix(id, "p_")
			long := len(tok) >= 8 // a short token (memory's counter) is a substring of random hex by chance
			if id == tok || bare == tok || (long && strings.Contains(id, tok)) || strings.Contains(tok, bare) {
				t.Errorf("pass id %s is made from a lease token", id)
			}
		}
	}
}
