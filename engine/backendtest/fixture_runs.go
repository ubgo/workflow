package backendtest

import (
	"errors"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// newRun is a run of a flow pinned to version 1, keyed when key is not "".
func newRun(flow, key string) backend.NewRun {
	return backend.NewRun{ID: journal.NewRunID(), Flow: flow, Key: key, Instance: journal.NewInstanceID(), Input: []byte(`{}`),
		InputFP: "sha256:" + flow + "/" + key, Codec: "json", KeyHash: "sha256", Version: 1}
}

// create creates the runs and returns their ids.
func (f *fixture) create(runs ...backend.NewRun) []workflow.RunID {
	f.t.Helper()
	cs, err := f.be.Create(f.ctx, runs...)
	if err != nil {
		f.t.Fatalf("create: %v", err)
	}
	ids := make([]workflow.RunID, len(cs))
	for i, c := range cs {
		ids[i] = c.ID
	}
	return ids
}

// createRun creates createRun run of flow and returns its id.
func (f *fixture) createRun(flow string) workflow.RunID {
	f.t.Helper()
	return f.create(newRun(flow, ""))[0]
}

// tryCreate creates one run and returns what Create says of it.
func (f *fixture) tryCreate(r backend.NewRun) (backend.Created, error) {
	cs, err := f.be.Create(f.ctx, r)
	if err != nil {
		return backend.Created{}, err
	}
	return cs[0], nil
}

// get reads a run's row.
func (f *fixture) get(id workflow.RunID) backend.RunRow {
	f.t.Helper()
	r, err := f.be.Get(f.ctx, workflow.RunRef{ID: id})
	if err != nil {
		f.t.Fatalf("get %s: %v", id, err)
	}
	return r
}

// wantStatus fails the case unless the run is in want.
func (f *fixture) wantStatus(id workflow.RunID, want workflow.RunStatus) {
	f.t.Helper()
	if got := f.get(id).Status; got != want {
		f.t.Fatalf("run %s is %s, want %s", id, got, want)
	}
}

// wantGone fails the case when the backend has the run.
func (f *fixture) wantGone(what string, ref workflow.RunRef) {
	f.t.Helper()
	if r, err := f.be.Get(f.ctx, ref); !errors.Is(err, journal.ErrNotFound) {
		f.t.Fatalf("%s: %+v, %v; want ErrNotFound", what, r, err)
	}
}

// cancel cancels a run and checks the answer: ended is true only when this
// call's own write ended the run, and false with any error.
func (f *fixture) cancel(what string, id workflow.RunID, ended bool, want error) {
	f.t.Helper()
	cs, err := f.be.Cancel(f.ctx, id)
	c, got := journal.ChangeOf(cs, id)
	if !errors.Is(err, want) {
		f.t.Fatalf("cancel of %s: %v, want %v", what, err, want)
	}
	if got != ended || got && c.Status != journal.RunCancelled {
		f.t.Fatalf("cancel of %s answered %+v; ended by it: want %v", what, cs, ended)
	}
}

// request is a claim of node for version 1 of the flows.
func (f *fixture) request(node string, max int, flows ...string) backend.ClaimRequest {
	fl := map[string]backend.ServedFlow{}
	for _, name := range flows {
		fl[name] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1}}}
	}
	return backend.ClaimRequest{Node: node, Flows: fl, Max: max, Lease: f.lease, Holds: []string{"codec:json"}, LiveWithin: time.Minute}
}

// claim claims up to max runs of the flows.
func (f *fixture) claim(node string, max int, flows ...string) []backend.Claimed {
	f.t.Helper()
	cs, _, err := f.be.Claim(f.ctx, f.request(node, max, flows...))
	if err != nil {
		f.t.Fatalf("claim: %v", err)
	}
	return cs
}

// claimWith claims up to 10 runs of flow with the request changed by edit.
func (f *fixture) claimWith(flow string, edit func(*backend.ClaimRequest)) []backend.Claimed {
	f.t.Helper()
	req := f.request("n1", 10, flow)
	edit(&req)
	cs, _, err := f.be.Claim(f.ctx, req)
	if err != nil {
		f.t.Fatalf("claim: %v", err)
	}
	return cs
}

// claimAs claims one run of flow with bodies of the versions given.
func (f *fixture) claimAs(node, flow string, max int, vs ...backend.ServedVersion) []backend.Claimed {
	f.t.Helper()
	req := f.request(node, max)
	req.Flows[flow] = backend.ServedFlow{Versions: vs}
	cs, _, err := f.be.Claim(f.ctx, req)
	f.noErr("claim", err)
	return cs
}

const liveWithin = 3 * time.Second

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
	f.noErr("claim", err)
	return cs
}

// claimOne claims the one due run of flow, which must be id.
func (f *fixture) claimOne(flow string, id workflow.RunID) backend.Claimed {
	f.t.Helper()
	cs := f.claim("n1", 10, flow)
	if len(cs) != 1 || cs[0].Row.ID != id {
		f.t.Fatalf("claim of %s took %d runs, want run %s alone", flow, len(cs), id)
	}
	return cs[0]
}

// createInQueue creates a run of flow in queue q.
func (f *fixture) createInQueue(flow, q string) workflow.RunID {
	f.t.Helper()
	nr := newRun(flow, "")
	nr.Queue = q
	return f.create(nr)[0]
}

// ids are the claimed run ids.
func ids(cs []backend.Claimed) []workflow.RunID {
	out := make([]workflow.RunID, len(cs))
	for i, c := range cs {
		out[i] = c.Row.ID
	}
	return out
}

// settle settles a pass and fails the case on an error.
func (f *fixture) settle(c backend.Claimed, s journal.Settlement) {
	f.t.Helper()
	s.Run = c.Row.ID
	if _, err := f.be.Settle(f.ctx, c.Lease, s); err != nil {
		f.t.Fatalf("settle %s: %v", s.Status, err)
	}
}

// done ends a pass done.
func (f *fixture) done(c backend.Claimed) {
	f.t.Helper()
	f.settle(c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`), Codec: journal.JSONCodec})
}

// nextGeneration is the settlement that continues a run as new.
func nextGeneration(instance string) journal.Settlement {
	return journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`{"page":2}`), Codec: journal.JSONCodec,
		Writer: "v1 main.Page", Instance: instance}}
}

// continueAsNew ends the generation of the pass by continuing as new.
func (f *fixture) continueAsNew(c backend.Claimed) {
	f.t.Helper()
	f.settle(c, nextGeneration(journal.NewInstanceID()))
}

// rec is a record of a Run call at key.
func rec(key string, s journal.Status) journal.Record {
	return journal.Record{Key: key, ID: key, Kind: journal.KindRun, Status: s, Attempt: 1}
}

// records are what a pass of the run would read.
func (f *fixture) records(id workflow.RunID) []journal.Record {
	f.t.Helper()
	s, err := f.be.Snapshot(f.ctx, id)
	f.noErr("snapshot", err)
	return s.Records
}

// signals are the kept signals of a name the run's journal holds.
func (f *fixture) signals(id workflow.RunID, name string) []journal.Record {
	f.t.Helper()
	var out []journal.Record
	for _, r := range f.records(id) {
		if r.Kind == journal.KindSignal && r.ID == name {
			out = append(out, r)
		}
	}
	return out
}

// view is the run as an operator sees it, nil when the backend shows none.
func (f *fixture) view(id workflow.RunID) *journal.View {
	f.t.Helper()
	b, ok := f.be.(backend.Viewer)
	if !ok || !backend.Has(f.be, backend.CapView) {
		return nil
	}
	v, err := b.View(f.ctx, id)
	f.noErr("view", err)
	return &v
}

// history is the run's past stretches; the case is skipped on a backend that
// shows none.
func (f *fixture) history(id workflow.RunID) []journal.Stretch {
	f.t.Helper()
	v := f.view(id)
	if v == nil {
		f.t.Skip("the backend shows no whole run")
	}
	return v.Past
}

// limiter is the backend's Limiter, or the case is skipped.
func (f *fixture) limiter() backend.Limiter {
	f.t.Helper()
	f.need(backend.CapLimits)
	return f.be.(backend.Limiter)
}

// admit asks for the claimed run's slots under the keys.
func (f *fixture) admit(c backend.Claimed, max map[string]backend.Limit, keys ...journal.LimitKey) bool {
	f.t.Helper()
	ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: keys, Max: max})
	if err != nil {
		f.t.Fatalf("admit %s: %v", c.Row.ID, err)
	}
	return ok
}

// holdAndPark admits a new run of the flow under the keys and parks it, due at once.
func (f *fixture) holdAndPark(flow string, keys ...journal.LimitKey) workflow.RunID {
	f.t.Helper()
	id := f.createRun(flow)
	c := f.claimOne(flow, id)
	if !f.admit(c, nil, keys...) {
		f.t.Fatalf("the first run under %v was refused", keys)
	}
	f.settle(c, journal.Settlement{Status: journal.RunWaiting, DueAt: f.now()})
	return id
}

// versioner is the backend's FlowVersioner, or the case is skipped.
func (f *fixture) versioner() backend.FlowVersioner {
	f.t.Helper()
	f.need(backend.CapFlowVersions)
	return f.be.(backend.FlowVersioner)
}

// flowVersions reads a flow's version row.
func (f *fixture) flowVersions(flow string) backend.FlowVersions {
	f.t.Helper()
	v, err := f.versioner().FlowVersion(f.ctx, backend.FlowVersionOp{Flow: flow})
	f.noErr("read flow versions", err)
	return v
}

// changeVersions writes a flow's version row on its current revision.
func (f *fixture) changeVersions(op backend.FlowVersionOp) backend.FlowVersions {
	f.t.Helper()
	op.Change, op.Rev = true, f.flowVersions(op.Flow).Rev
	v, err := f.versioner().FlowVersion(f.ctx, op)
	f.noErr("change flow versions", err)
	return v
}

// versionCount is the Versions count of one flow and pin; zero when not listed.
func (f *fixture) versionCount(flow string, pin int) backend.VersionCount {
	f.t.Helper()
	vs, err := f.be.Versions(f.ctx)
	if err != nil {
		f.t.Fatalf("versions: %v", err)
	}
	for _, v := range vs {
		if v.Flow == flow && v.Pin == pin {
			return v
		}
	}
	return backend.VersionCount{}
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
	f.noErr("nodes", err)
	return ns
}

func (f *fixture) pruner() backend.Pruner {
	f.t.Helper()
	f.need(backend.CapPrune)
	return f.be.(backend.Pruner)
}

func (f *fixture) prune(n int) int {
	f.t.Helper()
	now, _ := f.be.Now(f.ctx)
	got, err := f.pruner().Prune(f.ctx, backend.PruneRequest{Before: now, N: n})
	if err != nil {
		f.t.Fatal(err)
	}
	return got
}

// querier is the backend's Querier, or the case is skipped.
func (f *fixture) querier() backend.Querier {
	f.t.Helper()
	f.need(backend.CapQuery)
	return f.be.(backend.Querier)
}

// query returns the ids of a page's runs and where the next one starts.
func (f *fixture) query(q backend.RunQuery) ([]workflow.RunID, workflow.RunID) {
	f.t.Helper()
	p, err := f.querier().Query(f.ctx, q)
	f.noErr("query", err)
	out := make([]workflow.RunID, len(p.Runs))
	for i, r := range p.Runs {
		out[i] = r.ID
	}
	return out, p.Next
}

func (f *fixture) scheduler() backend.Scheduler {
	f.t.Helper()
	f.need(backend.CapSchedules)
	return f.be.(backend.Scheduler)
}
