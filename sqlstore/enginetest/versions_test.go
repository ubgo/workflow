package enginetest_test

import (
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestVersionsWalksNoEndedRuns: Versions counts the runs not ended through
// the index (status, flow, pin), so ended runs, however many, add nothing to
// its cost (6.9; M3 final review, minor 8: a negated status walked every
// row). Measured at 100,000 rows with WFTEST_MEASURE set.
func TestVersionsWalksNoEndedRuns(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		table := runsTable(e, r.loc)
		tmpl := r.done("", false)
		measure := func() time.Duration {
			const k = 10
			var total time.Duration
			for range k {
				began := time.Now()
				if _, err := r.be.Versions(r.ctx); err != nil {
					t.Fatal(err)
				}
				total += time.Since(began)
			}
			return total / k
		}
		base := measure()
		n := scaleN()
		cloneRun(t, r.s, table, string(tmpl), n)
		backlog := measure()
		t.Logf("Versions: %s beside one ended run, %s beside %d", base.Round(time.Microsecond), backlog.Round(time.Microsecond), n+1)
		if backlog > 10*base+5*time.Millisecond {
			t.Fatalf("Versions beside %d ended runs took %s, against %s beside one", n+1, backlog, base)
		}
	})
}
