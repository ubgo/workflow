package admin_test

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// keeper is a backend that also keeps its workers.
type keeper struct {
	*memory.Backend
	nodes  []backend.NodeInfo
	within time.Duration
}

func (k *keeper) Has(c backend.Capability) bool { return c == backend.CapNodes }

func (k *keeper) Heartbeat(context.Context, backend.NodeInfo) error { return nil }

func (k *keeper) Leave(context.Context, string) error { return nil }

func (k *keeper) Nodes(_ context.Context, within time.Duration) ([]backend.NodeInfo, error) {
	k.within = within
	return k.nodes, nil
}

// forgetful is a backend that keeps no workers.
type forgetful struct{ *memory.Backend }

func (forgetful) Has(c backend.Capability) bool { return c != backend.CapNodes }

// The workers list shows what a backend with NodeKeeper answers, over the time
// WithNodesWithin sets, and names the missing ability on one without it.
func TestWorkersList(t *testing.T) {
	wd := newWorld(t)
	seen := wd.clock.Now()
	k := &keeper{Backend: wd.be, nodes: []backend.NodeInfo{{Node: "web-1", Bodies: map[string][]backend.ServedVersion{"order": {{Version: 1}, {Version: 2}}}, Seen: seen}, {Node: "web-2", Seen: seen.Add(-time.Minute)}}}
	eng := engine.New(k)
	var got struct{ Nodes []admin.Node }
	rec := do(t, newHandler(t, admin.New(eng, admin.WithNodesWithin(7*time.Minute)), (&allowAll{}).auth()), "GET", "/nodes", "")
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("%d %s %v", rec.Code, rec.Body, err)
	}
	if k.within != 7*time.Minute || len(got.Nodes) != 2 || got.Nodes[0].Node != "web-1" || !reflect.DeepEqual(got.Nodes[0].Flows, map[string][]int{"order": {1, 2}}) || !got.Nodes[0].Seen.Equal(seen) {
		t.Fatalf("asked for %s, got %+v", k.within, got.Nodes)
	}
	// The page reads each worker's flows, also of one that serves none.
	if strings.Contains(rec.Body.String(), `"flows":null`) {
		t.Errorf("a worker with no flows: %s", rec.Body)
	}

	if rec := do(t, newHandler(t, admin.New(engine.New(forgetful{wd.be})), (&allowAll{}).auth()), "GET", "/nodes", ""); rec.Code == http.StatusOK || !strings.Contains(rec.Body.String(), string(backend.CapNodes)) {
		t.Fatalf("a backend that keeps no workers answered %d %s", rec.Code, rec.Body)
	}
}
