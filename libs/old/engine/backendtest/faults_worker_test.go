package backendtest_test

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var workerFaults = []fault{
	{"a second worker of an engine finds no run", []string{"worker/stops-claiming-and-is-taken-back"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			if strings.HasSuffix(r.Node, "/2") {
				return nil, nil, nil
			}
			return b.Claim(ctx, r)
		}}
	}},
	{"a worker that asks for no run is given one", []string{"worker/stops-claiming-and-is-taken-back"}, func(*memory.Backend) on {
		return on{request: func(r *backend.ClaimRequest) { r.Max = max(r.Max, 1) }}
	}},
}

// takeBackEnv says that TestTakeBackSeesARenewalThatMovesNothing runs as its own child.
const takeBackEnv = "WF_BACKEND_TAKEBACK"

// unrenewed is a backend that answers a renewal and keeps nothing of it.
type unrenewed struct{ *memory.Backend }

func (unrenewed) Renew(context.Context, workflow.RunID, journal.Lease, time.Duration) (bool, error) {
	return false, nil
}

// TakeBack is no case of Suite, so its fault stands here.
func TestTakeBackSeesARenewalThatMovesNothing(t *testing.T) {
	if os.Getenv(takeBackEnv) != "" {
		backendtest.TakeBack(t, unrenewed{memory.New()})
		return
	}
	t.Parallel() // it mostly waits
	cmd := exec.Command(os.Args[0], "-test.count=1", "-test.timeout=100s", "-test.run", pattern(t.Name()))
	cmd.Env = append(os.Environ(), takeBackEnv+"=1")
	out, err := cmd.CombinedOutput()
	if s := string(out); err == nil || !strings.Contains(s, "another worker claimed 1 runs") || strings.Contains(s, "panic:") {
		t.Fatalf("TakeBack on a backend that keeps no renewal: %v\n%s", err, s)
	}
}
