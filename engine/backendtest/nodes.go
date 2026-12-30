package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
)

func init() {
	register("nodes/silent-node-is-not-live", nodesSilent)
	register("nodes/renewal-keeps-a-node-live", nodesRenewal)
	register("versions/fleet-follows-the-live-nodes", versionsFleetLive)
}

// serve records a node that serves the versions, live while it was seen
// within a second.
func (f *fixture) serve(node, flow string, max int, vs ...int) []backend.Claimed {
	f.t.Helper()
	req := f.request(node, max)
	req.LiveWithin = liveWithin
	var sv []backend.ServedVersion
	for _, v := range vs {
		sv = append(sv, backend.ServedVersion{Version: v})
	}
	req.Flows[flow] = backend.ServedFlow{Versions: sv}
	cs, _, err := f.be.Claim(f.ctx, req)
	f.no("claim", err)
	return cs
}

const liveWithin = 3 * time.Second

// nodesSilent: a node that neither claimed nor renewed for LiveWithin serves
// nothing any more.
func nodesSilent(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.one("sn")
	f.serve("n1", "sn", 0, 1)
	if !f.version("sn", 1).Served {
		t.Fatal("version 1 is not served right after a node claimed with it")
	}
	f.wait(liveWithin + liveWithin/4)
	if f.version("sn", 1).Served {
		t.Fatal("version 1 is served by a node not seen for longer than LiveWithin")
	}
}

// nodesRenewal: a renewal counts as being seen, so a worker busy on long
// passes stays live. A backend may write a node's time as rarely as every
// quarter of LiveWithin.
func nodesRenewal(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("rl")
	cs := f.serve("n1", "rl", 1, 1)
	if len(cs) != 1 {
		t.Fatalf("claim took %d runs, want 1", len(cs))
	}
	f.wait(3 * liveWithin / 4)
	_, err := f.be.Renew(f.ctx, id, cs[0].Lease, f.lease)
	f.no("renew", err)
	f.wait(liveWithin / 2) // 1.25 of the window after the claim, 0.5 after the renewal
	if !f.version("rl", 1).Served {
		t.Fatal("version 1 is not served, though its node renewed a lease within LiveWithin")
	}
}

// versionsFleetLive: a deploy moves the current version once the last old
// worker is gone, and a rollback lowers it; when the live nodes share no
// version it stays where it was (design 4.9 point 7).
func versionsFleetLive(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.versioner()
	at := func(when string, want int) {
		t.Helper()
		if v := f.versions("fl"); v.Mode != "fleet" || v.Current != want {
			t.Fatalf("%s: mode %q, current %d; want fleet and %d", when, v.Mode, v.Current, want)
		}
	}
	f.serve("old", "fl", 0, 1)
	at("one node on version 1", 1)
	f.serve("new", "fl", 0, 2)
	at("a node on 2 beside one on 1", 1)
	f.wait(liveWithin + liveWithin/4)
	f.serve("new", "fl", 0, 2)
	at("the old node gone", 2)
	f.wait(liveWithin + liveWithin/4)
	f.serve("old", "fl", 0, 1)
	at("rolled back", 1)
	v := f.versions("fl")
	if n := len(v.Log); n != 3 || v.Log[n-1].Current != 1 || v.Log[n-1].By != "fleet" || v.Log[n-1].At.IsZero() {
		t.Fatalf("the version log is %+v, want three changes by the fleet, the last to 1", v.Log)
	}
	if len(v.Nodes) != 1 || v.Nodes[0].Node != "old" || len(v.Nodes[0].Flows["fl"]) != 1 {
		t.Fatalf("the live nodes are %+v, want old alone, serving version 1", v.Nodes)
	}
}
