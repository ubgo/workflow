package enginetest_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAStartOutsideTheYearsIsRefused: a start may be given to the last second of the year
// 9999, in any zone, and a later one, which stands for "never" in many programs, is
// ErrMisuse on each backend, in the app's transaction too. SQL saves a run as JSON, which
// has no such year, so it failed with an error of its own where memory took the run.
func TestAStartOutsideTheYearsIsRefused(t *testing.T) {
	job := workflow.Define("far-start", func(workflow.Ctx, int) (int, error) { return 0, nil })
	last := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	east, west := time.FixedZone("east", 14*3600), time.FixedZone("west", -12*3600)
	check := func(t *testing.T, host workflow.Host) {
		t.Helper()
		for what, at := range map[string]time.Time{
			"now": {}, "long ago": time.Unix(0, 0), "the last second": last, "the same in a zone where it is 10000": last.In(east),
		} {
			if _, err := job.Start(t.Context(), host, 1, workflow.At(at)); err != nil {
				t.Errorf("a start at %s: %v", what, err)
			}
		}
		for what, at := range map[string]time.Time{
			"never": time.Unix(1<<40, 0), "a second more": last.Add(time.Second),
			"a second more, in a zone where it is 9999": last.Add(time.Second).In(west), "before the year 0": time.Date(-1, 1, 1, 0, 0, 0, 0, time.UTC),
		} {
			if _, err := job.Start(t.Context(), host, 1, workflow.At(at)); !errors.Is(err, workflow.ErrMisuse) {
				t.Errorf("a start at %s: %v, want ErrMisuse", what, err)
			}
		}
	}
	t.Run("memory", func(t *testing.T) { check(t, engine.New(memory.New())) })
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		s := e.Open(t, e.Loc(t))
		eng := engine.New(s.Backend())
		check(t, eng)
		tx, err := s.DB().BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		check(t, eng.Tx(tx))
	})
}
