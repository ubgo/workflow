package workflow_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
)

// capsByKey is a MaxRunsOf that answers from a map, and an error for the key
// "broken".
func capsByKey(caps map[string]int) func(context.Context, string) (int, error) {
	return func(_ context.Context, key string) (int, error) {
		if key == "broken" {
			return 0, errors.New("settings store unreachable")
		}
		return caps[key], nil
	}
}

func TestConcurrencyLimitCapFor(t *testing.T) {
	ctx := context.Background()
	fixed := workflow.ConcurrencyLimit{MaxRuns: 2}
	if got := fixed.CapFor(ctx, "acme"); got != 2 {
		t.Errorf("without MaxRunsOf: CapFor = %d, want MaxRuns 2", got)
	}
	l := workflow.ConcurrencyLimit{MaxRuns: 2, MaxRunsOf: capsByKey(map[string]int{"acme": 5, "widgets": 0, "demo": -1})}
	for _, tc := range []struct {
		key  string
		want int // 0: no cap (larger than any count of runs)
	}{
		{"acme", 5},
		{"broken", 2},
	} {
		if got := l.CapFor(ctx, tc.key); got != tc.want {
			t.Errorf("CapFor(%q) = %d, want %d", tc.key, got, tc.want)
		}
	}
	for _, key := range []string{"widgets", "demo"} {
		if got := l.CapFor(ctx, key); got != workflow.NoCap {
			t.Errorf("CapFor(%q) = %d, want no cap for an answer of 0 or less", key, got)
		}
	}
}

func TestMaxRunsOfRequiresAndScope(t *testing.T) {
	of := capsByKey(map[string]int{"acme": 1})
	withOf := func(name string) workflow.Workflow {
		wf := scoped(name, "workspace", 1, workflow.HoldWhileRunning)
		wf.ConcurrencyLimits[0].MaxRunsOf = of
		return wf
	}
	if !workflow.Requires(withOf("sync")).Has(workflow.CapsOf(workflow.CapMaxRunsOf)) {
		t.Errorf("Requires = %s, want MaxRunsOf", workflow.Requires(withOf("sync")))
	}
	if plain := scoped("sync", "", 1, ""); workflow.Requires(plain).Has(workflow.CapMaxRunsOf) {
		t.Errorf("a limit without MaxRunsOf: Requires = %s, want no MaxRunsOf", workflow.Requires(plain))
	}
	if got := workflow.CapMaxRunsOf.String(); got != "MaxRunsOf" {
		t.Errorf("CapMaxRunsOf.String() = %q", got)
	}
	if err := workflow.CheckConcurrencyScopes(withOf("check"), []workflow.Workflow{withOf("sync")}); err != nil {
		t.Errorf("both set MaxRunsOf on one scope: %v, want nil", err)
	}
	err := workflow.CheckConcurrencyScopes(scoped("check", "workspace", 1, workflow.HoldWhileRunning), []workflow.Workflow{withOf("sync")})
	if !errors.Is(err, workflow.ErrInvalid) || !strings.Contains(err.Error(), "MaxRunsOf") {
		t.Errorf("one sets MaxRunsOf, one does not: %v, want ErrInvalid naming MaxRunsOf", err)
	}
}
