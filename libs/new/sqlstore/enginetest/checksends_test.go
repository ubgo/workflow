package enginetest_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// A worker of a release that did not save what its bodies accept leaves a row
// without that field. It reads as "not known", so nobody is refused for it.
func TestCheckSendsOnARowOfAnOlderRelease(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		loc := e.Loc(t)
		s := e.Open(t, loc)
		if _, _, err := s.Backend().Claim(t.Context(), backend.ClaimRequest{Node: "n", Lease: time.Minute, LiveWithin: time.Hour,
			Flows: map[string]backend.ServedFlow{"cs": {Versions: []backend.ServedVersion{{Version: 1, Accepts: []string{}}}}}}); err != nil {
			t.Fatal(err)
		}
		web := engine.New(s.Backend(), engine.StartOnly(), engine.Logger(nil))
		ref := workflow.Ref[string, string]("cs", workflow.Accepts(workflow.NewSignal[string]("stop")))
		if err := web.CheckSends(t.Context(), ref); !errors.Is(err, workflow.ErrUnknownSignal) {
			t.Fatalf("a body that accepts nothing: %v, want ErrUnknownSignal", err)
		}
		served := ""
		if err := s.DB().QueryRow("SELECT served FROM " + e.Table(loc, "flow_nodes")).Scan(&served); err != nil {
			t.Fatal(err)
		}
		old := strings.Replace(served, `,"Accepts":[]`, "", 1)
		if old == served {
			t.Fatalf("the row is %s, want the accepted signals in it", served)
		}
		if _, err := s.DB().Exec("UPDATE " + e.Table(loc, "flow_nodes") + " SET served = '" + old + "'"); err != nil {
			t.Fatal(err)
		}
		if err := web.CheckSends(t.Context(), ref); err != nil {
			t.Fatalf("a row that does not say what the body accepts: %v", err)
		}
	})
}
