package enginetest_test

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// envMeasure runs the measurements, which take minutes and assert nothing
// but that they finish: WFTEST_MEASURE=1.
const envMeasure = "WFTEST_MEASURE"

// TestMeasureLongHistory measures what one call costs as a run's history
// grows: each call is two Puts (running, then done) and every 100 calls a
// pass reads the whole history (Snapshot), as a pass does after a park. The
// numbers set the history limits of design 5.4.
func TestMeasureLongHistory(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	n := 5000
	if v, err := strconv.Atoi(os.Getenv("WFTEST_MEASURE_CALLS")); err == nil {
		n = v
	}
	each(t, func(t *testing.T, e enginetest.Engine) {
		s := e.Open(t, e.Loc(t))
		ctx := context.Background()
		run := journal.NewRunID()
		b, err := s.Begin(ctx, journal.BeginRequest{Run: run, Flow: "long", Version: 1, Input: []byte(`{}`), InputFP: "sha256:0", Now: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		out := []byte(`{"id":"0123456789abcdef","amount":1234,"note":"a result about the size of a small API answer, sixty bytes"}`)
		window, start := time.Now(), time.Now()
		for i := 1; i <= n; i++ {
			key := "step#" + strconv.Itoa(i)
			r := journal.Record{Key: key, ID: "step", Kind: journal.KindDo, Action: "step", Status: journal.StatusRunning, Attempt: 1, Started: time.Now()}
			if err := s.Put(ctx, run, b.Lease, r); err != nil {
				t.Fatal(err)
			}
			r.Status, r.Output, r.Ended, r.Tries, r.Definite = journal.StatusDone, out, time.Now(), 1, true
			if err := s.Put(ctx, run, b.Lease, r); err != nil {
				t.Fatal(err)
			}
			if i%100 == 0 {
				calls := time.Since(window)
				snap := time.Now()
				if _, err := s.Snapshot(ctx, run); err != nil {
					t.Fatal(err)
				}
				if i%1000 == 0 {
					t.Logf("%s: %5d calls: last 100 calls %6.2f ms each, a Snapshot of the history %7.2f ms", e.Name, i,
						float64(calls.Microseconds())/100/1000, float64(time.Since(snap).Microseconds())/1000)
				}
				window = time.Now()
			}
		}
		t.Logf("%s: %d calls in %s", e.Name, n, time.Since(start).Round(time.Millisecond))
	})
}
