package enginetest_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// A run whose value never reaches Postgres within a lease ends, and its error says how
// big the value was and what to do. It was tried for ever. Each pass really loses its
// lease here: the big write holds the run's row, and the renewal waits for it.
func TestARunThatCannotSaveItsResultEnds(t *testing.T) {
	enginetest.PostgresOnly(t)
	small := func(context.Context) (string, error) { return "x", nil }
	big := func(context.Context) (string, error) { return string(bigValue()), nil }
	for name, body := range map[string]func(workflow.Ctx, string) (string, error){
		"result of a call": func(ctx workflow.Ctx, _ string) (string, error) {
			if _, err := workflow.Run(ctx, "read", big); err != nil {
				return "", err
			}
			return "read", nil
		},
		"result of a run": func(ctx workflow.Ctx, _ string) (string, error) {
			if _, err := workflow.Run(ctx, "read", small); err != nil {
				return "", err
			}
			return string(bigValue()), nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			p, e := newProxy(t, os.Getenv(enginetest.EnvPostgres))
			be := e.Open(t, e.Loc(t)).Backend()
			p.atMost(2 << 20)
			fl := workflow.Define("toobig", body)
			eng := engine.New(be, engine.Lease(3*time.Second), engine.Poll(50*time.Millisecond), engine.GiveBackDelay(50*time.Millisecond),
				engine.MaxReclaims(2), engine.Grace(time.Second), engine.Logger(nil))
			w := eng.Worker(engine.Slots(1))
			if err := w.Register(fl); err != nil {
				t.Fatal(err)
			}
			stop := launch(ctx, w)
			t.Cleanup(func() { _ = stop() })
			h, err := fl.Start(ctx, eng, "in", workflow.Key("k"))
			if err != nil {
				t.Fatal(err)
			}
			_, err = h.Result(ctx)
			if err == nil || ctx.Err() != nil {
				t.Fatalf("the run did not fail in time: %v", err)
			}
			var failed *workflow.RunError
			if !errors.As(err, &failed) {
				t.Errorf("%T, want the error of a run that failed", err)
			}
			for _, want := range []string{"2 passes", "MiB failed after", "longer Lease", "a reference"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error does not say %q: %v", want, err)
				}
			}
			t.Log(err)
		})
	}
}
