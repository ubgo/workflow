package outboxtest

import (
	"context"
	"fmt"
	"testing"

	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// TestAClaimTakesNoMoreThanItsBatch: a relay leases as many entries as its batch, also
// under a plan that reads the first due ones once for each entry of the table.
func TestAClaimTakesNoMoreThanItsBatch(t *testing.T) {
	r := newRig(t, enginetest.PostgresOnly(t))
	db := enginetest.PostgresPerRow(t)
	ob, err := outbox.New(db, pg.Dialect{}, outbox.WithTablePrefix(r.loc))
	if err != nil {
		t.Fatal(err)
	}

	// The first start holds the key for good, so each later one under it with
	// another input fails, and is dead at once.
	r.write(t, true, ship, order{Test: t.Name(), ID: "holder"}, outbox.Key("one"), outbox.KeepKey())
	first, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := first.Flush(r.ctx); err != nil || n != 1 {
		t.Fatalf("flush of the first entry: %d, %v", n, err)
	}
	for i := range 20 {
		r.write(t, true, ship, order{Test: t.Name(), ID: fmt.Sprint("late-", i)}, outbox.Key("one"), outbox.KeepKey())
	}

	const batch = 2
	left := -1 // entries still leased when the first of the batch is through
	relay, err := ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, outbox.WithBatchSize(batch), outbox.WithMaxAttempts(1),
		outbox.WithOnDead(func(ctx context.Context, _ outbox.DeadEntry, _ error) {
			if left >= 0 {
				return
			}
			if err := r.st.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+r.table()+" WHERE lease_token IS NOT NULL").Scan(&left); err != nil {
				t.Error(err)
			}
		}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := relay.Flush(r.ctx); err != nil {
		t.Fatal(err)
	}
	if left != batch-1 {
		t.Fatalf("after the first entry of a batch of %d, %d entries are leased, want %d", batch, left, batch-1)
	}
}
