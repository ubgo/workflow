package backendtest

import (
	"reflect"
	"slices"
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

func init() {
	register("nodes/listed-with-what-they-serve", nodesListed)
	register("nodes/heartbeat-counts", nodesHeartbeat)
	register("nodes/heartbeat-leaves-the-flow-row", nodesHeartbeatFlow)
	register("nodes/one-that-leaves-is-gone", nodesLeave)
	register("versions/keeps-what-a-body-accepts", versionsAccepts)
}

// keeper is the backend's node list; a backend without one skips the case.
func (f *fixture) keeper() backend.NodeKeeper {
	f.t.Helper()
	f.need(backend.CapNodes)
	return f.be.(backend.NodeKeeper)
}

// nodes are the nodes seen within LiveWithin.
func (f *fixture) nodes() []backend.NodeInfo {
	f.t.Helper()
	ns, err := f.keeper().Nodes(f.ctx, liveWithin)
	f.no("nodes", err)
	return ns
}

// nodesListed: one entry per node, by its id, over every flow it claimed for,
// with the versions it declared and when it was last seen. A renewal is being
// seen. A node not seen within the window is left out, and so is a flow the
// node was not seen on.
func nodesListed(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.keeper()
	id := f.one("la")
	req := f.request("n2", 1, "la", "lb")
	req.LiveWithin = liveWithin
	body := backend.ServedVersion{Version: 3, UpgradeFrom: 1, Queue: "q"}
	req.Flows["la"] = backend.ServedFlow{Versions: []backend.ServedVersion{body, {Version: 1}}}
	cs, _, err := f.be.Claim(f.ctx, req)
	f.no("claim", err)
	f.serve("n1", "lb", 0, 2)
	ns := f.nodes()
	if len(ns) != 2 || ns[0].Node != "n1" || ns[1].Node != "n2" {
		t.Fatalf("the nodes are %+v, want n1 and n2", ns)
	}
	n := ns[1]
	f.all("n2", n, check{"flows", len(n.Flows) == 2 && slices.Equal(n.Flows["la"], []int{3, 1}) && slices.Equal(n.Flows["lb"], []int{1})},
		check{"bodies", len(n.Bodies) == 2 && len(n.Bodies["la"]) == 2 && reflect.DeepEqual(n.Bodies["la"][0], body)}, check{"time", !n.Seen.IsZero()})
	f.wait(3 * liveWithin / 4)
	_, err = f.be.Renew(f.ctx, id, cs[0].Lease, f.lease)
	f.no("renew", err)
	f.wait(liveWithin / 2) // 1.25 of the window after the claims, 0.5 after the renewal
	ns = f.nodes()
	if len(ns) != 1 || ns[0].Node != "n2" || !ns[0].Seen.After(n.Seen) || len(ns[0].Flows) != 1 || len(ns[0].Bodies["la"]) != 2 {
		t.Fatalf("the nodes are %+v, want n2 alone, seen on la since it renewed", ns)
	}
}

// nodesHeartbeat: a heartbeat is being seen, for the list and for a flow's
// version: an old worker that only sends heartbeats holds the version back.
func nodesHeartbeat(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nk := f.keeper()
	f.versioner()
	f.serve("old", "hb", 0, 1)
	f.wait(3 * liveWithin / 4)
	f.no("heartbeat", nk.Heartbeat(f.ctx, backend.NodeInfo{Node: "old", Flows: map[string][]int{"hb": {1}, "hc": {4}}, Bodies: map[string][]backend.ServedVersion{"hb": {{Version: 1, ContinueFrom: 7}}}}))
	f.wait(liveWithin / 2)
	f.serve("new", "hb", 0, 2)
	if v := f.versions("hb"); v.Current != 1 {
		t.Fatalf("the current version is %d beside an old node that sends heartbeats, want 1", v.Current)
	}
	ns := f.nodes()
	if len(ns) != 2 || ns[1].Node != "old" || !slices.Equal(ns[1].Flows["hc"], []int{4}) || len(ns[1].Bodies["hb"]) != 1 || ns[1].Bodies["hb"][0].ContinueFrom != 7 {
		t.Fatalf("the nodes are %+v, want new and old, old with what its heartbeat says", ns)
	}
	f.wait(3 * liveWithin / 4) // 1.25 of the window after the heartbeat
	f.serve("new", "hb", 0, 2)
	if v := f.versions("hb"); v.Current != 2 {
		t.Fatalf("the current version is %d after the old node fell silent, want 2", v.Current)
	}
}

// nodesHeartbeatFlow: a heartbeat for a flow no claim has named makes the node
// seen and nothing else: the flow has no version yet, and its first claim still
// chooses its mode.
func nodesHeartbeatFlow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nk := f.keeper()
	f.versioner()
	f.no("heartbeat", nk.Heartbeat(f.ctx, backend.NodeInfo{Node: "n1", Flows: map[string][]int{"hf": {1}}}))
	if ns := f.nodes(); len(ns) != 1 || !slices.Equal(ns[0].Flows["hf"], []int{1}) {
		t.Fatalf("the nodes are %+v, want n1 with hf", ns)
	}
	if v := f.versions("hf"); v.Current != 0 || v.Rev != 0 {
		t.Fatalf("the flow row is %+v after a heartbeat, want none", v)
	}
	req := f.request("n1", 0, "hf")
	req.Manual, req.LiveWithin = true, liveWithin
	_, _, err := f.be.Claim(f.ctx, req)
	f.no("claim", err)
	if v := f.versions("hf"); v.Mode != "set" || v.Current != 1 {
		t.Fatalf("after a manual claim the flow row is %+v, want mode set and version 1", v)
	}
}

// nodesLeave: a node that stopped cleanly is gone at once, from the list and
// from what a flow's version waits for; the others stay, and it may come back.
func nodesLeave(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nk := f.keeper()
	f.versioner()
	f.serve("old", "lf", 0, 1)
	f.serve("old", "lg", 0, 1)
	f.serve("new", "lf", 0, 2)
	f.no("leave", nk.Leave(f.ctx, "old"))
	f.no("leave of a node nobody knows", nk.Leave(f.ctx, "other"))
	if ns := f.nodes(); len(ns) != 1 || ns[0].Node != "new" {
		t.Fatalf("the nodes are %+v, want new alone", ns)
	}
	f.serve("newer", "lf", 0, 2)
	if v := f.versions("lf"); v.Current != 2 {
		t.Fatalf("the current version is %d after the old node left, want 2", v.Current)
	}
	f.serve("old", "lg", 0, 1)
	if ns := f.nodes(); len(ns) != 3 {
		t.Fatalf("the nodes are %+v, want old back beside new and newer", ns)
	}
}

// versionsAccepts: a flow's version row says which signals each live body
// accepts, by the node's claim and by its heartbeat. A body that says it accepts
// none is told apart from one that says nothing, a worker of an older release.
func versionsAccepts(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.versioner()
	bodies := []backend.ServedVersion{{Version: 1}, {Version: 2, Accepts: []string{}}, {Version: 3, Accepts: []string{"cancel", "paid"}}}
	said := func(when string, want []backend.ServedVersion) {
		t.Helper()
		ns := f.versions("va").Nodes
		if len(ns) != 1 || !reflect.DeepEqual(ns[0].Bodies["va"], want) {
			t.Fatalf("%s the flow's nodes are %#v, want one with the bodies %#v", when, ns, want)
		}
	}
	f.claimAs("n1", "va", 0, bodies...)
	said("after a claim", bodies)
	if !backend.Has(f.be, backend.CapNodes) {
		return
	}
	bodies[1].Accepts = nil
	f.no("heartbeat", f.keeper().Heartbeat(f.ctx, backend.NodeInfo{Node: "n1", Bodies: map[string][]backend.ServedVersion{"va": bodies}}))
	said("after a heartbeat", bodies)
}
