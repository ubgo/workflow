package enginetest_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// lacksGone asks which runs a worker lacks that has the key "here" alone, and
// expects one entry: the key "gone" of the flow "held", with the run id.
func (r *deadRig) lacksGone(id workflow.RunID) {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
	defer cancel()
	got, err := r.be.Lacked(ctx, backend.LackedQuery{Holds: func(need string) bool { return need == "hash:here" }, Before: r.clk.Now()})
	if err != nil || len(got) != 1 || got[0].Flow != "held" || got[0].Need != "hash:gone" || got[0].Run != id {
		r.t.Fatalf("lacked: %+v, %v; want the run %s for the key gone alone", got, err, id)
	}
}

// under makes a due run of the flow "held" under a hash key.
func (r *deadRig) under(key string) workflow.RunID {
	r.t.Helper()
	nr := queuedRun("held", "hmac-sha256/"+key)
	r.add(nr)
	r.clk.Advance(time.Millisecond)
	return nr.ID
}

// TestLackedReadsNoBacklog (Postgres): beside 10,000 due runs under a key nobody
// has, 10,000 ended ones under it and 10,000 due ones under a key the caller has,
// looking for runs nobody opens reads a few index entries.
func TestLackedReadsNoBacklog(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	r.ctx = limited(t, 2*time.Minute)
	table, db := r.e.Table(r.loc, "runs"), r.s.DB()
	db.SetMaxOpenConns(1) // one connection, whose counters the test flushes itself
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(r.ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	clones := func(id workflow.RunID, prefix string) {
		t.Helper()
		exec("INSERT INTO "+table+" SELECT (jsonb_populate_record(r, jsonb_build_object('id', '"+prefix+"' || g))).* FROM "+
			table+" r, generate_series(1, 10000) g WHERE r.id = $1", string(id))
	}
	ended := r.under("gone")
	req := claimOf("held", 1)
	req.Holds = func(string) bool { return true }
	cs, _, err := r.be.Claim(r.ctx, req)
	if err != nil || len(cs) != 1 {
		t.Fatalf("claim: %d runs, %v", len(cs), err)
	}
	if _, err := r.be.Settle(r.ctx, cs[0].Lease, journal.Settlement{Run: ended, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
		t.Fatal(err)
	}
	clones(ended, "z-ended-")
	oldest := r.under("gone")
	clones(oldest, "z-due-") // due at the same time, with higher ids
	clones(r.under("here"), "z-here-")
	exec("VACUUM ANALYZE " + table)
	read := func() (n int64) {
		t.Helper()
		exec("SELECT pg_stat_force_next_flush()")
		exec("SELECT pg_stat_clear_snapshot()")
		if err := db.QueryRowContext(r.ctx, "SELECT (SELECT SUM(idx_tup_read) FROM pg_stat_user_indexes WHERE relname = $1) + (SELECT seq_tup_read FROM pg_stat_user_tables WHERE relname = $1)", table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := read()
	r.lacksGone(oldest)
	if n := read() - before; n > 40 {
		t.Fatalf("looking for runs nobody opens read %d rows of 30,000", n)
	}
}

// TestLackedWaitsForNoLock: while another client has changed every run and not
// yet committed, looking for runs nobody opens answers at once.
func TestLackedWaitsForNoLock(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		id := r.under("gone")
		r.under("here")
		tx, err := r.s.DB().BeginTx(r.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(r.ctx, strings.ReplaceAll("UPDATE {runs} SET queue = queue", "{runs}", e.Table(r.loc, "runs"))); err != nil {
			t.Fatal(err)
		}
		r.lacksGone(id)
	})
}
