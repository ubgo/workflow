package enginetest_test

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAClaimThatTookTooLongSaysSo (Postgres, whose lock of a table holds up a read too):
// what a claim does first waits for a lock until nearly half of the lease is over. It takes
// no run and returns an error that says why: without one, Engine.Idle would take the empty
// answer for the end of the work. The next claim has the run.
func TestAClaimThatTookTooLongSaysSo(t *testing.T) {
	var log bytes.Buffer // read when no claim runs
	r := newRig(t, limited(t, time.Minute), enginetest.PostgresOnly(t), nil, logged(&log))
	id := r.create("slow")
	if cs := r.claim(1, "nothing"); len(cs) != 0 || log.Len() != 0 {
		t.Fatalf("setting: %d runs, log %s", len(cs), &log)
	}
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(r.ctx, "LOCK TABLE "+r.loc+"limits IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	type answer struct {
		runs []backend.Claimed
		err  error
	}
	claimed := make(chan answer, 1)
	go func() {
		cs, _, err := r.be.Claim(r.ctx, claimBy("n1", 5*time.Second, 1, "slow"))
		claimed <- answer{cs, err}
	}()
	// two seconds are what a claim with so short a lease may use before it takes runs
	const q = `SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'
		AND position($1 in query) > 0 AND clock_timestamp() - query_start > interval '2200 milliseconds'`
	until(t, r.ctx, "the claim to have waited long enough", func() bool {
		var n int
		if err := r.s.DB().QueryRowContext(r.ctx, q, "FROM "+r.loc+"limits").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	})
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if a := <-claimed; len(a.runs) != 0 {
		t.Fatalf("setting: the slow claim took %d runs, want none", len(a.runs))
	} else if a.err == nil || !strings.Contains(a.err.Error(), "took no run") || !strings.Contains(a.err.Error(), "of 5s") {
		t.Errorf("a run is due, and the claim that did not come to it says %v", a.err)
	}
	if cs := r.claim(1, "slow"); len(cs) != 1 || cs[0].Row.ID != id {
		t.Errorf("the next claim took %d runs, want the one that is due", len(cs))
	}
}
