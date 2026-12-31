package outboxtest

import (
	"bytes"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// TestADamagedEntryStopsNoOther (SQLite, which allows it): the priority of one entry is no
// number any more. The entries behind it are started all the same, also by a relay whose
// batch is one entry. It is named in the log, stays, and starts once it is mended and
// its lease is over.
func TestADamagedEntryStopsNoOther(t *testing.T) {
	r := newRig(t, enginetest.SQLite())
	var log bytes.Buffer
	ob, err := outbox.New(r.st.DB(), r.e.Dialect(), outbox.WithLogger(slog.New(slog.NewTextHandler(&log, nil))))
	if err != nil {
		t.Fatal(err)
	}
	set := func(q string, args ...any) {
		t.Helper()
		if _, err := r.st.DB().ExecContext(r.ctx, "UPDATE "+r.table()+" SET "+q, args...); err != nil {
			t.Fatal(err)
		}
	}
	bad := r.write(t, true, ship, order{Test: t.Name(), ID: "bad"})
	r.write(t, true, ship, order{Test: t.Name(), ID: "good"})
	r.write(t, true, other, order{Test: t.Name(), ID: "other"})
	set("priority = 'high' WHERE id = ?", bad)
	relay, err := ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship), outbox.Target(other)}, outbox.WithBatchSize(1))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := relay.Flush(r.ctx); err != nil || n != 2 || r.pending(t) != 1 {
		t.Fatalf("the flush did %d entries, %v, and %d are left; want 2, and the damaged one left", n, err, r.pending(t))
	}
	if n := strings.Count(log.String(), bad); n != 1 {
		t.Errorf("the log names the entry %d times, want once: %s", n, log.String())
	}
	set("priority = 0, lease_until = 0 WHERE id = ?", bad)
	if n, err := relay.Flush(r.ctx); err != nil || n != 1 || r.pending(t) != 0 {
		t.Errorf("mended: the flush did %d entries, %v, and %d are left; want 1 and 0", n, err, r.pending(t))
	}
}

// TestADamagedDeadEntryHidesNoOther (SQLite): the list of the dead has the others, names
// the damaged one in its error, and goes on behind it.
func TestADamagedDeadEntryHidesNoOther(t *testing.T) {
	r := newRig(t, enginetest.SQLite())
	var ids []string
	for _, id := range []string{"a", "b", "c"} {
		ids = append(ids, r.write(t, true, ship, order{Test: t.Name(), ID: id}))
	}
	for _, q := range []string{"status = 'dead'", "attempts = 'many' WHERE id = '" + ids[1] + "'"} {
		if _, err := r.st.DB().ExecContext(r.ctx, "UPDATE "+r.table()+" SET "+q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		q       outbox.DeadQuery
		want    []string
		damaged []string
	}{
		{outbox.DeadQuery{}, []string{ids[0], ids[2]}, ids[1:2]},
		{outbox.DeadQuery{Limit: 1, After: ids[0]}, nil, ids[1:2]},
		{outbox.DeadQuery{Limit: 1, After: ids[1]}, ids[2:], nil},
	} {
		got, err := r.ob.ListDead(r.ctx, c.q)
		var have, names []string
		for _, e := range got {
			have = append(have, e.ID)
		}
		if damaged := new(backend.DamagedError); errors.As(err, &damaged) {
			names, err = damaged.Names, nil
		}
		if err != nil || !slices.Equal(have, c.want) || !slices.Equal(names, c.damaged) {
			t.Errorf("%+v: %v, damaged %v, %v; want %v and %v", c.q, have, names, err, c.want, c.damaged)
		}
	}
}
