package enginetest_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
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
	if err != nil || got.Partial || len(got.Runs) != 1 || got.Runs[0].Flow != "held" || got.Runs[0].Need != "hash:gone" || got.Runs[0].Run != id {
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

// rowsRead is how many rows and index entries of the runs this store's one
// connection has read (Postgres).
func (r *rig) rowsRead() (n int64) {
	r.t.Helper()
	db, table := r.s.DB(), r.e.Table(r.loc, "runs")
	for _, q := range []string{"SELECT pg_stat_force_next_flush()", "SELECT pg_stat_clear_snapshot()"} {
		if _, err := db.ExecContext(r.ctx, q); err != nil {
			r.t.Fatal(err)
		}
	}
	if err := db.QueryRowContext(r.ctx, "SELECT (SELECT SUM(idx_tup_read) FROM pg_stat_user_indexes WHERE relname = $1) + (SELECT seq_tup_read FROM pg_stat_user_tables WHERE relname = $1)", table).Scan(&n); err != nil {
		r.t.Fatal(err)
	}
	return n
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
	before := r.rowsRead()
	r.lacksGone(oldest)
	if n := r.rowsRead() - before; n == 0 || n > 40 { // it found a run, so a count of 0 stands still
		t.Fatalf("looking for runs nobody opens read %d rows of 30,000, want a few", n)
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

// countedCtx is a ctx that counts how often somebody asks whether it has ended, and has
// ended after the first left times.
type countedCtx struct {
	context.Context
	left, n atomic.Int64
}

func (c *countedCtx) Err() error {
	if c.n.Add(1) > c.left.Load() {
		return context.Canceled
	}
	return c.Context.Err()
}

// hurried is a ctx whose time is used up, though nobody has ended it yet.
type hurried struct{ context.Context }

func (hurried) Deadline() (time.Time, bool) { return time.Now().Add(-time.Second), true }

// halfway is a ctx whose first answer comes when more than half of its time is over.
type halfway struct {
	context.Context
	past context.Context // ends then
}

func (h halfway) Err() error {
	<-h.past.Done()
	return h.Context.Err()
}

// TestLackedStopsAtManyPriorities: an app may use a time or an amount as the
// priority. Of 3,000 of them under one lost key, those of ended runs cost a look
// nothing: it finds the run due longest and is not partial. Of 3,000 of delayed runs it
// takes the first ones and says that it is partial. It still finds the flow behind
// them, and it stops when its caller's ctx has ended or half its time is used.
func TestLackedStopsAtManyPriorities(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		r.ctx = limited(t, 2*time.Minute)
		r.s.DB().SetMaxOpenConns(1) // one connection, whose counters rowsRead flushes
		table := e.Table(r.loc, "runs")
		exec := func(q string) {
			t.Helper()
			if _, err := r.s.DB().ExecContext(r.ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		const lost, ranks = "hmac-sha256/gone", 3000
		cloneRun(t, r.s, table, string(r.under("gone")), ranks)
		// The clone cN has the rank N. The one with the later rank is due longer. The
		// others have no claim time, as runs that ended.
		exec("UPDATE " + table + " SET rank = CAST(substr(id, 2) AS INTEGER), claim_at = CASE id WHEN 'c100' THEN 2000 WHEN 'c2000' THEN 1000 END WHERE id LIKE 'c%' AND length(id) < 10")
		behind := queuedRun("later", lost)
		r.add(behind)
		r.clk.Advance(time.Millisecond)
		if e.Name == "postgres" {
			exec("VACUUM ANALYZE " + table)
		}
		look := func(ctx context.Context) (backend.LackedPage, error) {
			return r.be.Lacked(ctx, backend.LackedQuery{Before: r.clk.Now()})
		}
		if got, err := look(r.ctx); err != nil || got.Partial || len(got.Runs) != 2 || got.Runs[0].Run != "c2000" || got.Runs[1].Run != behind.ID {
			t.Fatalf("beside ended runs: %+v, %v; want the run c2000, the flow behind it, and that it is not partial", got, err)
		}

		// The others are due in an hour: the run c2000 is behind the bound.
		exec("UPDATE " + table + " SET claim_at = " + strconv.FormatInt(r.clk.Now().Add(time.Hour).UnixNano(), 10) + " WHERE claim_at IS NULL AND id LIKE 'c%' AND length(id) < 10")
		if e.Name == "postgres" {
			exec("VACUUM ANALYZE " + table)
		}

		var before int64
		if e.Name == "postgres" {
			before = r.rowsRead()
		}
		ctx := &countedCtx{Context: r.ctx}
		ctx.left.Store(1 << 40)
		got, err := look(ctx)
		if err != nil || !got.Partial || len(got.Runs) != 2 || got.Runs[0].Run != "c100" || got.Runs[1].Run != behind.ID {
			t.Fatalf("lacked: %+v, %v; want the run c100, the flow behind it, and that it is partial", got, err)
		}
		if n := ctx.n.Load(); n < 200 || n > 1000 {
			t.Errorf("it asked its ctx %d times, want about once for each of 200 parts of %d", n, ranks)
		}
		if e.Name == "postgres" {
			if n := r.rowsRead() - before; n > 1500 {
				t.Errorf("it read %d index entries, with %d priorities", n, ranks)
			}
		}

		ctx = &countedCtx{Context: r.ctx}
		ctx.left.Store(50)
		if got, err := look(ctx); !errors.Is(err, context.Canceled) || len(got.Runs) != 0 {
			t.Errorf("under a ctx that ended: %+v, %v; want its error", got, err)
		}
		if n := ctx.n.Load(); n > 120 {
			t.Errorf("it asked its ctx %d times, which had ended after 50", n)
		}

		if got, err := look(hurried{r.ctx}); err != nil || !got.Partial || len(got.Runs) != 0 {
			t.Errorf("with its time used up: %+v, %v; want nothing found, and that it is partial", got, err)
		}
		whole, end := context.WithTimeout(r.ctx, 2*time.Second)
		defer end()
		past, endPast := context.WithTimeout(r.ctx, 1100*time.Millisecond)
		defer endPast()
		if got, err := look(halfway{whole, past}); err != nil || !got.Partial || len(got.Runs) != 0 {
			t.Errorf("with half its time used: %+v, %v; want nothing found, and that it is partial", got, err)
		}
	})
}
