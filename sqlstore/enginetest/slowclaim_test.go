package enginetest_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAClaimThatTookTooLongSaysSo: what a claim does first waits for a lock until half of
// the lease is over. It takes no run, and the log says why; the next claim has it. The lock
// is one that only Postgres has.
func TestAClaimThatTookTooLongSaysSo(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		if e.Name != "postgres" {
			t.Skip("no lock of a table that holds up a read")
		}
		var log bytes.Buffer // read when no claim runs
		r := newRig(t, limited(t, time.Minute), e, nil, logged(&log))
		id := r.create("slow")
		if cs := r.claim(1, "nothing"); len(cs) != 0 || log.Len() != 0 {
			t.Fatalf("setting: %d runs, log %s", len(cs), &log)
		}
		tx, err := r.s.DB().BeginTx(r.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(r.ctx, "LOCK TABLE "+e.Table(r.loc, "limits")+" IN ACCESS EXCLUSIVE MODE"); err != nil {
			t.Fatal(err)
		}
		const lease = 5 * time.Second
		go func() {
			time.Sleep(lease / 2) // real time has to pass here: the claim measures how long it waited for the database
			_, _ = tx.ExecContext(context.Background(), "ROLLBACK")
		}()
		cs, _, err := r.be.Claim(r.ctx, claimBy("n1", lease, 1, "slow"))
		if err != nil || len(cs) != 0 {
			t.Fatalf("setting: the slow claim took %d runs, %v; want none and no error", len(cs), err)
		}
		if got := log.String(); !strings.Contains(got, "took no run") || !strings.Contains(got, "lease=5s") {
			t.Errorf("the log does not say why the claim took nothing: %q", got)
		}
		if cs := r.claim(1, "slow"); len(cs) != 1 || cs[0].Row.ID != id {
			t.Errorf("the next claim took %d runs, want the one that is due", len(cs))
		}
	})
}
