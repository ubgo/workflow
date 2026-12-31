package enginetest_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/ubgo/sqlb/pg"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

const parallelPlans = "max_parallel_workers_per_gather"

// planWatch asks, before each statement on the tables of prefix, whether its
// transaction may use parallel plans.
type planWatch struct {
	prefix          string
	serial, planned atomic.Int64
}

func (w *planWatch) TraceQueryStart(ctx context.Context, conn *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if conn.PgConn().TxStatus() == 'T' && strings.Contains(d.SQL, w.prefix+"runs") {
		res, err := conn.PgConn().Exec(ctx, "SHOW "+parallelPlans).ReadAll()
		if err == nil && string(res[0].Rows[0][0]) == "0" {
			w.serial.Add(1)
		} else {
			w.planned.Add(1)
		}
	}
	return ctx
}

func (*planWatch) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TestTransactionsUseNoParallelPlan (Postgres): a parallel plan leaves shared
// memory taken for as long as its connection lives, and a server with little of
// it then refuses an admission. So the store turns such plans off in its transactions:
// one write and two reads are watched here. The connection has the server's setting
// again after each.
func TestTransactionsUseNoParallelPlan(t *testing.T) {
	r := newWakeRig(t, enginetest.PostgresOnly(t))
	w := &planWatch{prefix: r.loc}
	db := tracedDB(t, w)
	db.SetMaxOpenConns(1)
	setting := func() (v string) {
		t.Helper()
		if err := db.QueryRowContext(r.ctx, "SHOW "+parallelPlans).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	was := setting()
	if was == "0" {
		t.Skip("this server uses no parallel plans")
	}
	s, err := sqlstore.Open(db, pg.Dialect{}, sqlstore.WithTablePrefix(r.loc))
	if err != nil {
		t.Fatal(err)
	}
	be := s.Backend()
	for what, use := range map[string]func() error{
		"a write": func() error { _, err := be.Create(r.ctx, planRun()); return err },
		"a read":  func() error { _, err := be.Query(r.ctx, backend.RunQuery{Flow: "plan"}); return err },
		"a view": func() error {
			_, err := be.View(r.ctx, journal.RunID(r.create("plan")))
			return err
		},
	} {
		w.serial.Store(0)
		if err := use(); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if w.serial.Load() == 0 {
			t.Errorf("%s: no statement of its transaction was seen", what)
		}
		if n := w.planned.Swap(0); n != 0 {
			t.Errorf("%s: %d statements may use a parallel plan", what, n)
		}
		if now := setting(); now != was {
			t.Errorf("%s left %s at %s on its connection, it was %s", what, parallelPlans, now, was)
		}
	}
}
