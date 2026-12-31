package outboxtest

import (
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// envMeasure runs the claim measurements, which take a while and assert
// nothing but that they finish: WFTEST_MEASURE=1.
const envMeasure = "WFTEST_MEASURE"

// backlog inserts n due entries of flow in one statement. Their input does
// not decode, so a relay fails each at once: a Flush then costs one claim
// and the failure writes of one batch, the same before and after a change
// to the claim.
func (r *rig) backlog(t *testing.T, flow, prefix string, n int) {
	cols := "id, flow, version, input, run_key, keep_key, run_at, queue, priority, labels, status, attempts, due, lease_until, created_at"
	var q string
	if r.e.Name == "postgres" {
		q = "INSERT INTO " + r.table() + " (" + cols + ") SELECT '" + prefix + "' || g, $1, 0, convert_to('0', 'UTF8'), NULL, 0, 0, '', 0, '{}', 'pending', 0, 1, 0, 1 FROM generate_series(1, $2) g"
	} else {
		q = "INSERT INTO " + r.table() + " (" + cols + ") WITH RECURSIVE c(g) AS (SELECT 1 UNION ALL SELECT g + 1 FROM c WHERE g < ?2) SELECT '" + prefix + "' || g, ?1, 0, CAST('0' AS BLOB), NULL, 0, 0, '', 0, '{}', 'pending', 0, 1, 0, 1 FROM c"
	}
	if _, err := r.st.DB().ExecContext(r.ctx, q, flow, n); err != nil {
		t.Fatal(err)
	}
	if r.e.Name == "postgres" {
		if _, err := r.st.DB().ExecContext(r.ctx, "ANALYZE "+r.table()); err != nil {
			t.Fatal(err)
		}
	} else if _, err := r.st.DB().ExecContext(r.ctx, "ANALYZE"); err != nil {
		t.Fatal(err)
	}
}

// flushTime is the median time of five Flushes of one batch of 10.
func (r *rig) flushTime(t *testing.T, relay *outbox.Relay) time.Duration {
	var d []time.Duration
	for range 5 {
		start := time.Now()
		if _, err := relay.Flush(r.ctx); err != nil {
			t.Fatal(err)
		}
		d = append(d, time.Since(start))
	}
	for i := range d {
		for j := i + 1; j < len(d); j++ {
			if d[j] < d[i] {
				d[i], d[j] = d[j], d[i]
			}
		}
	}
	return d[len(d)/2]
}

// TestMeasureClaim times a claim of one batch over 100,000 due entries of
// the routed flow (finding: the claim sorted the whole backlog), and over
// 100,000 due entries of a flow no relay routes beside 50 routed ones
// (finding: unrouted entries were scanned at every poll).
func TestMeasureClaim(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		r.backlog(t, ship.Name(), "routed-", 100000)
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, outbox.WithBatchSize(10), outbox.WithBackoff(0, 0))
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("100,000 routed due entries: one flush of 10 takes %s", r.flushTime(t, relay))
	})
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		r.backlog(t, other.Name(), "unrouted-", 100000)
		r.backlog(t, ship.Name(), "routed-", 50)
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, outbox.WithBatchSize(10), outbox.WithBackoff(0, 0))
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("100,000 unrouted and 50 routed due entries: one flush of 10 takes %s", r.flushTime(t, relay))
	})
}
