package enginetest_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestTwoTransactionsStartOneKey (Postgres): two transactions of the app start a run
// under one key at once, as one webhook that is delivered twice does. The one that
// waited for the other's commit gets the other's run and ErrExists, and goes on.
func TestTwoTransactionsStartOneKey(t *testing.T) {
	r := newRig(t, limited(t, time.Minute), enginetest.PostgresOnly(t), nil)
	eng := engine.New(r.be)
	fl := workflow.Define("hook", func(_ workflow.Ctx, in string) (string, error) { return in, nil })
	first, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Rollback() }()
	won, err := fl.Start(r.ctx, eng.Tx(first), "x", workflow.Key("delivery-1"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = second.Rollback() }()
	var late workflow.Handle[string]
	end := overOrWaits(t, r.ctx, r.s.DB(), r.loc, func() (err error) {
		late, err = fl.Start(r.ctx, eng.Tx(second), "x", workflow.Key("delivery-1"))
		if !errors.Is(err, workflow.ErrExists) {
			t.Errorf("the second start answers %v, want ErrExists", err)
		}
		return nil
	})
	if err := first.Commit(); err != nil {
		t.Fatal(err)
	}
	end()
	if late.Ref() != won.Ref() {
		t.Errorf("the second start names %v, want %v", late.Ref(), won.Ref())
	}
	if _, err := second.ExecContext(r.ctx, "SELECT 1"); err != nil {
		t.Errorf("the app's transaction does not go on: %v", err)
	}
	if err := second.Commit(); err != nil {
		t.Error(err)
	}
	if n := r.countRuns("flow = 'hook'"); n != 1 {
		t.Errorf("%d runs, want 1", n)
	}
}
