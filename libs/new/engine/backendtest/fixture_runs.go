package backendtest

import (
	"errors"
	"slices"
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

// createRun creates one run of flow and returns its id.
func (f *fixture) createRun(flow string) workflow.RunID {
	f.t.Helper()
	return f.create(newRun(flow, ""))[0]
}

// tryCreate creates one run and returns the answer of Create, for a case that
// looks at the answer or expects an error.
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
	return backend.ClaimRequest{Node: node, Flows: fl, Max: max, Lease: f.lease, LiveWithin: time.Minute}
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

// holding makes a claim one of a worker that has what needs name, and no more.
func holding(needs ...string) func(*backend.ClaimRequest) {
	return func(r *backend.ClaimRequest) { r.Holds = func(n string) bool { return slices.Contains(needs, n) } }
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

// claimAs claims up to max runs of flow for a node that has the bodies vs.
func (f *fixture) claimAs(node, flow string, max int, vs ...backend.ServedVersion) []backend.Claimed {
	f.t.Helper()
	req := f.request(node, max)
	req.Flows[flow] = backend.ServedFlow{Versions: vs}
	cs, _, err := f.be.Claim(f.ctx, req)
	f.noErr("claim", err)
	return cs
}

// liveWithin is how long a node counts as live after it was last seen, in the
// cases about nodes.
const liveWithin = 3 * time.Second

// serve claims for a node that serves the versions, which counts as being seen:
// the node is live for liveWithin.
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

// settle ends the pass c with s, and fails the case on an error.
func (f *fixture) settle(c backend.Claimed, s journal.Settlement) {
	f.t.Helper()
	s.Run = c.Row.ID
	if _, err := f.be.Settle(f.ctx, c.Lease, s); err != nil {
		f.t.Fatalf("settle %s: %v", s.Status, err)
	}
}

// done ends the pass c, and its run, as done.
func (f *fixture) done(c backend.Claimed) {
	f.t.Helper()
	f.settle(c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`), Codec: journal.JSONCodec})
}

// nextGeneration is the settlement of a run that continues as new. instance is
// the id of the next generation.
func nextGeneration(instance string) journal.Settlement {
	return journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`{"page":2}`), Codec: journal.JSONCodec,
		Writer: "v1 main.Page", Instance: instance}}
}

// giveBack gives back a run whose Admit was refused. The Admit has done that
// already, and the engine does nothing more with the run: this is a give back that
// comes late, whose lease is over (ErrLeaseLost). What the case asks after it shows
// that it does no harm.
func (f *fixture) giveBack(c backend.Claimed) {
	f.t.Helper()
	if _, err := f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Abandon: true}); err != nil && !errors.Is(err, journal.ErrLeaseLost) {
		f.t.Fatalf("give back: %v", err)
	}
}

// continueAsNew ends the pass c with a continue as new: the run goes on in its
// next generation.
func (f *fixture) continueAsNew(c backend.Claimed) {
	f.t.Helper()
	f.settle(c, nextGeneration(journal.NewInstanceID()))
}

// rec is a record of a Run call at key.
func rec(key string, s journal.Status) journal.Record {
	return journal.Record{Key: key, ID: key, Kind: journal.KindRun, Status: s, Attempt: 1}
}

// records are the records the next pass of the run would read, signals included.
func (f *fixture) records(id workflow.RunID) []journal.Record {
	f.t.Helper()
	s, err := f.be.Snapshot(f.ctx, id)
	f.noErr("snapshot", err)
	return s.Records
}

// signals are the signals of a name in the journal of the run.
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

// view is the run with its whole history, or nil on a backend that cannot show
// it.
func (f *fixture) view(id workflow.RunID) *journal.View {
	f.t.Helper()
	if !backend.Has(f.be, backend.CapView) {
		return nil
	}
	v, err := f.viewer().View(f.ctx, id)
	f.noErr("view", err)
	return &v
}

// history are the ended attempts and generations of the run. The case is skipped
// on a backend that cannot show them.
func (f *fixture) history(id workflow.RunID) []journal.Stretch {
	f.t.Helper()
	v := f.view(id)
	if v == nil {
		f.t.Skip("the backend shows no whole run")
	}
	return v.Past
}

// wantOldEnd checks that the end of the child that c's call at key started is once
// in the history of the parent, on a backend that can show it. c is the pass that
// made the call, which is history by now.
func (f *fixture) wantOldEnd(c backend.Claimed, key string) {
	f.t.Helper()
	v := f.view(c.Row.ID)
	if v == nil {
		return
	}
	n := 0
	for _, s := range v.Past {
		for _, r := range s.Records {
			if r.Kind == journal.KindSignal && r.ID == address(c, key).EndSignal() {
				n++
			}
		}
	}
	if n != 1 {
		f.t.Errorf("the history has %d ends of the child of %s, want 1: a late end is kept with the call it belongs to", n, key)
	}
}

// admit asks for a slot under each of the keys for the claimed run, and reports
// whether it got them. max holds the answers of MaxOf, by key.
func (f *fixture) admit(c backend.Claimed, max map[string]backend.Limit, keys ...journal.LimitKey) bool {
	f.t.Helper()
	ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: keys, Max: max})
	if err != nil {
		f.t.Fatalf("admit %s: %v", c.Row.ID, err)
	}
	return ok
}

// holdAndPark gives a new run of the flow a slot of each key and lets it wait,
// due at once.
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

// flowVersions reads a flow's version row.
func (f *fixture) flowVersions(flow string) backend.FlowVersions {
	f.t.Helper()
	v, err := f.versioner().FlowVersion(f.ctx, backend.FlowVersionOp{Flow: flow})
	f.noErr("read flow versions", err)
	return v
}

// changeVersions writes a flow's version row, on the revision it has now.
func (f *fixture) changeVersions(op backend.FlowVersionOp) backend.FlowVersions {
	f.t.Helper()
	op.Change, op.Rev = true, f.flowVersions(op.Flow).Rev
	v, err := f.versioner().FlowVersion(f.ctx, op)
	f.noErr("change flow versions", err)
	return v
}

// versionCount is what Versions counts for a flow and a pinned version, zero
// when it lists neither.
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

// nodes are the nodes seen within liveWithin.
func (f *fixture) nodes() []backend.NodeInfo {
	f.t.Helper()
	ns, err := f.keeper().Nodes(f.ctx, liveWithin)
	f.noErr("nodes", err)
	return ns
}

// prune deletes up to n runs that ended before now, and returns how many went.
func (f *fixture) prune(n int) int {
	f.t.Helper()
	now := f.now()
	got, err := f.pruner().Prune(f.ctx, backend.PruneRequest{Before: now, N: n})
	if err != nil {
		f.t.Fatal(err)
	}
	return got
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
