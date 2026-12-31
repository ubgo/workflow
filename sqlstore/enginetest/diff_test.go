package enginetest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestDifferential is the randomised invariant test: random calls of
// the Backend interface, from several workers' point of view, go to the
// memory backend and to the SQL backend on one fake clock, and every
// answer and every run row must be the same on both.
//
// The rules of a run (package journal) are the same code on both sides, so a fault in
// them is not seen here: the tests of that package look for those. What is compared is
// what each backend writes itself: claims, limits, pauses, schedules, prune, queries,
// and how a run is loaded and saved.
//
// WFTEST_DIFF_SEEDS sets the number of seeds (default 30), each with
// WFTEST_DIFF_STEPS calls (default 300).
func TestDifferential(t *testing.T) {
	seeds, steps := envInt("WFTEST_DIFF_SEEDS", 30), envInt("WFTEST_DIFF_STEPS", 300)
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		n := seeds
		if e.Name != "sqlite" {
			n = max(seeds/3, 1)
		}
		ran, accepted := 0, map[string]int{}
		for seed := range n {
			t.Run(strconv.Itoa(seed), func(t *testing.T) {
				ran++
				d := newDiff(t, e, uint64(seed))
				d.accepted = accepted
				for i := range steps {
					d.step(i)
					if t.Failed() {
						t.Logf("seed %d failed at step %d; the calls:\n%s", seed, i, strings.Join(d.log, "\n"))
						if os.Getenv("WFTEST_DIFF_DUMP") != "" {
							d.dump()
						}
						return
					}
				}
			})
		}
		if n >= 30 && ran == n && steps >= 300 {
			cameUp(t, accepted, "create", "a run claimed", "settle", "admit", "deliver", "operator", "move", "a schedule advanced")
		}
	})
}

// cameUp fails the test when something was never counted: two stores that refuse a call
// alike agree, so a kind of call that never goes through compares almost nothing.
func cameUp(t *testing.T, count map[string]int, want ...string) {
	t.Helper()
	for _, what := range want {
		t.Logf("%s: %d times", what, count[what])
		if count[what] == 0 {
			t.Errorf("no %q in all these seeds: nothing of it was compared", what)
		}
	}
}

type diff struct {
	t          *testing.T
	ctx        context.Context
	rnd        *rand.Rand
	clk        *clock.Fake
	mem        *memory.Backend
	sql        *sqlstore.Backend
	ids        []workflow.RunID
	leases     map[workflow.RunID]journal.Lease
	inSQL      map[journal.Lease]journal.Lease // a lease of mem: the SQL store's of the same claim
	byOperator map[workflow.RunID]time.Time    // operator leases not given back, and when they end
	next       int
	log        []string
	accepted   map[string]int // the calls no store refused, by what they were; nil: not counted
}

func (d *diff) wasAccepted(what string) {
	if d.accepted != nil {
		d.accepted[what]++
	}
}

func newDiff(t *testing.T, e enginetest.Engine, seed uint64) *diff {
	clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
	loc := e.Loc(t)
	t.Cleanup(func() { allNamed(t, e, loc) })
	return &diff{t: t, ctx: context.Background(), rnd: rand.New(rand.NewPCG(seed, 7)), clk: clk, mem: memory.New(memory.WithClock(clk)),
		sql: e.Open(t, loc, sqlstore.WithClock(clk)).Backend(), leases: map[workflow.RunID]journal.Lease{}, inSQL: map[journal.Lease]journal.Lease{}, byOperator: map[workflow.RunID]time.Time{}}
}

func (d *diff) pick(xs ...string) string { return xs[d.rnd.IntN(len(xs))] }

func (d *diff) anyID() workflow.RunID {
	if len(d.ids) == 0 || d.rnd.IntN(20) == 0 {
		return "nope"
	}
	return d.ids[d.rnd.IntN(len(d.ids))]
}

// took keeps the leases of a claim both answered alike. Tokens are random, so
// each has its own for the same lease; a row claimed under one is named by it.
func (d *diff) took(a, b []backend.Claimed) {
	theirs := map[workflow.RunID]journal.Lease{}
	for _, c := range b {
		theirs[c.Row.ID] = c.Lease
	}
	for _, c := range a {
		d.leases[c.Row.ID], d.inSQL[c.Lease] = c.Lease, theirs[c.Row.ID]
	}
}

// sqlLease is the SQL store's lease of the claim that gave l; for a token no
// claim gave, that token, which no run holds there either.
func (d *diff) sqlLease(l journal.Lease) journal.Lease {
	if its, ok := d.inSQL[l]; ok {
		return its
	}
	return l
}

func (d *diff) anyLease() (workflow.RunID, journal.Lease, bool) {
	if len(d.leases) == 0 {
		return "", journal.Lease{}, false
	}
	ids := make([]workflow.RunID, 0, len(d.leases))
	for id := range d.leases {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	id := ids[d.rnd.IntN(len(ids))]
	l := d.leases[id]
	if d.rnd.IntN(15) == 0 { // a stale token
		l.Token += "0"
	}
	return id, l, true
}

func (d *diff) limits() []journal.LimitKey {
	var out []journal.LimitKey
	if d.rnd.IntN(3) == 0 {
		out = append(out, journal.LimitKey{Key: d.pick("L1", "L2"), Max: d.rnd.IntN(3), ReleaseWhileWaiting: d.rnd.IntN(2) == 0})
	}
	if d.rnd.IntN(8) == 0 {
		out = append(out, journal.LimitKey{Key: "~sched", Max: 1})
	}
	return out
}

func (d *diff) newRun() backend.NewRun {
	d.next++
	id := workflow.RunID(fmt.Sprintf("r%04d", d.next))
	in := []byte(fmt.Sprintf(`{"n":%d}`, d.rnd.IntN(2)))
	nr := backend.NewRun{ID: id, Instance: "i" + string(id), Flow: d.pick("a", "b"), Input: in, InputFP: string(in), Codec: "json", Queue: d.pick("", "", "q1"),
		Priority: d.rnd.IntN(3), Limits: d.limits(), Version: d.rnd.IntN(3)}
	if d.rnd.IntN(2) == 0 {
		nr.Key = d.pick("k1", "k2", "k3")
		nr.KeepKey = d.rnd.IntN(3) == 0
	}
	if d.rnd.IntN(3) == 0 {
		nr.DueAt = d.clk.Now().Add(time.Duration(d.rnd.IntN(4)) * time.Second)
	}
	if len(d.ids) > 0 && d.rnd.IntN(3) == 0 { // a run a body made, under a key kept for it
		nr.MadeBy = d.ids[d.rnd.IntN(len(d.ids))]
		nr.KeepKey = nr.Key != ""
	}
	if d.rnd.IntN(5) == 0 {
		nr.Signal = &journal.Record{ID: "go", DeliveryID: fmt.Sprintf("d%d", d.next), Output: []byte(`1`), Codec: "json"}
	}
	return nr
}

func (d *diff) served() map[string]backend.ServedFlow {
	out := map[string]backend.ServedFlow{}
	for _, f := range []string{"a", "b"} {
		switch d.rnd.IntN(4) {
		case 0:
		case 1:
			out[f] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1}}}
		case 2:
			out[f] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 2, UpgradeFrom: 1}}}
		default:
			out[f] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1}, {Version: 2, ContinueFrom: 1}}}
		}
		if g, ok := out[f]; ok { // a worker's start, and the defaults its build declares
			g.Since = time.Date(2027, 1, 4, 8, d.rnd.IntN(3), 0, 0, time.UTC)
			for i := range g.Versions {
				g.Versions[i].Queue = d.pick("", "", "q1")
			}
			out[f] = g
		}
	}
	return out
}

// op is one kind of random call and how often it comes, beside the others.
type op struct {
	weight int
	name   string
	run    func(i int)
}

// oneOf makes one of the calls, drawn by their weights.
func oneOf(rnd *rand.Rand, i int, ops []op) {
	sum := 0
	for _, o := range ops {
		sum += o.weight
	}
	at := rnd.IntN(sum)
	for _, o := range ops {
		if at -= o.weight; at < 0 {
			o.run(i)
			return
		}
	}
}

// step makes one random call on both backends and compares.
func (d *diff) step(i int) {
	oneOf(d.rnd, i, d.calls())
	d.rows()
}

// calls are the calls step makes.
func (d *diff) calls() []op {
	plain := func(f func()) func(int) { return func(int) { f() } }
	return []op{
		{15, "create", plain(d.create)},
		{17, "claim", plain(d.claim)},
		{15, "settle", d.settle},
		{7, "renew", plain(d.renew)},
		{8, "admit", plain(d.admit)},
		{6, "deliver", d.deliver},
		{3, "cancel", plain(d.cancel)},
		{2, "resume", plain(d.resume)},
		{12, "advance", plain(d.advance)},
		{3, "pause", plain(d.pause)},
		{2, "setLimit", plain(d.setLimit)},
		{2, "holding", plain(d.holding)},
		{2, "versions", plain(d.versions)},
		{1, "query", plain(d.query)},
		{1, "pruneAll", plain(d.pruneAll)},
		{2, "move", plain(d.move)},
		{4, "cancelMatching", plain(d.cancelMatching)},
		{3, "schedule", plain(d.schedule)},
		{1, "flowVersion", plain(d.flowVersion)},
		{2, "operate", plain(d.operate)},
	}
}

// create makes one run or two.
func (d *diff) create() {
	ctx := d.ctx
	runs := []backend.NewRun{d.newRun()}
	if d.rnd.IntN(4) == 0 {
		runs = append(runs, d.newRun())
	}
	d.note("create %+v", runs)
	a, ea := d.mem.Create(ctx, runs...)
	b, eb := d.sql.Create(ctx, runs...)
	if d.same("create", ea, eb) && ea == nil {
		d.eq("create", a, b)
		for _, c := range a {
			if !c.Existing {
				d.ids = append(d.ids, c.ID)
			}
		}
	} else if ea != nil && eb != nil && len(runs) > 1 {
		// The SQL store writes a batch in one transaction, all or none;
		// the memory backend keeps the runs before the one that failed.
		// Check that SQL made none of them, then give it memory's part.
		for _, nr := range runs {
			if _, err := d.sql.Get(ctx, workflow.RunRef{ID: nr.ID}); !errors.Is(err, workflow.ErrNotFound) && !d.known(nr.ID) {
				d.t.Errorf("create: a failed batch left %s in SQL (%v)", nr.ID, err)
			}
		}
		for i, c := range a {
			got, err := d.sql.Create(ctx, runs[i])
			if err != nil {
				d.t.Errorf("create: resync %s: %v", runs[i].ID, err)
			} else {
				d.eq("create again", c, got[0])
			}
			if !c.Existing {
				d.ids = append(d.ids, c.ID)
			}
		}
	}
}

// claim leases some runs, or all that can be taken.
func (d *diff) claim() {
	ctx := d.ctx
	req := backend.ClaimRequest{Node: d.pick("n1", "n2"), Flows: d.served(), Max: 1 + d.rnd.IntN(3),
		Lease: time.Duration(1+d.rnd.IntN(4)) * time.Second, Manual: d.rnd.IntN(2) == 0}
	// LiveWithin 0: every claim writes its node, where sqlstore otherwise
	// writes one at most each quarter of it and memory at every claim.
	if d.rnd.IntN(4) == 0 {
		req.Queues = []string{d.pick("", "q1")}
	}
	loose := d.reclaims()
	if loose {
		req.Max = 1000
	}
	d.note("claim %+v (all: %v)", req, loose)
	a, ca, ea := d.mem.Claim(ctx, req)
	b, cb, eb := d.sql.Claim(ctx, req)
	d.changes("claim", ca, cb)
	if d.same("claim", ea, eb) && ea == nil {
		if loose {
			sortClaims(a)
			sortClaims(b)
		}
		d.eq("claim", claimed(a), claimed(b))
		d.took(a, b)
		if len(a) > 0 {
			d.wasAccepted("a run claimed")
		}
	}
}

// settle ends a pass in one of seven ways.
func (d *diff) settle(i int) {
	ctx := d.ctx
	id, l, ok := d.anyLease()
	if !ok {
		return
	}
	s := journal.Settlement{Run: id}
	switch d.rnd.IntN(7) {
	case 0:
		s.Status, s.Output, s.Codec = journal.RunDone, []byte(`"ok"`), "json"
	case 1:
		s.Status, s.Err = journal.RunFailed, &journal.SavedError{Msg: "boom"}
	case 2:
		s.Status = journal.RunWaiting
		s.Waits = []journal.Waiting{{Kind: journal.KindWait, Key: "w#1", Signal: "go"}}
		if d.rnd.IntN(2) == 0 {
			s.DueAt = d.clk.Now().Add(time.Duration(d.rnd.IntN(4)) * time.Second)
		}
	case 3:
		s.Status, s.DueAt = journal.RunQueued, d.clk.Now().Add(time.Duration(d.rnd.IntN(3))*time.Second)
	case 4:
		s.Abandon = true
	case 5:
		s.Status, s.Continue = journal.RunQueued, &journal.Continue{Input: []byte(`{"n":9}`), Codec: "json", Instance: fmt.Sprintf("c%d", i)}
	default:
		s.Status = journal.RunCancelled
	}
	d.note("settle %s token %s %+v", id, l.Token, s)
	ca, ea := d.mem.Settle(ctx, l, s)
	cb, eb := d.sql.Settle(ctx, d.sqlLease(l), s)
	d.changes("settle", ca, cb)
	d.same("settle", ea, eb)
	delete(d.leases, id)
}

// renew extends a lease.
func (d *diff) renew() {
	ctx := d.ctx
	id, l, ok := d.anyLease()
	if !ok {
		return
	}
	dur := time.Duration(1+d.rnd.IntN(4)) * time.Second
	d.note("renew %s %s %v", id, l.Token, dur)
	a, ea := d.mem.Renew(ctx, id, l, dur)
	b, eb := d.sql.Renew(ctx, id, d.sqlLease(l), dur)
	if d.same("renew", ea, eb) && ea == nil {
		d.eq("renew", a, b)
	}
}

// admit asks for slots of some limits for a leased run.
func (d *diff) admit() {
	ctx := d.ctx
	id, l, ok := d.anyLease()
	if !ok {
		return
	}
	a := backend.Admission{Run: id, Lease: l, Keys: nil}
	for _, k := range []string{"L1", "L2"} {
		if d.rnd.IntN(2) == 0 {
			a.Keys = append(a.Keys, journal.LimitKey{Key: k, Max: d.rnd.IntN(3), ReleaseWhileWaiting: d.rnd.IntN(2) == 0})
		}
	}
	if d.rnd.IntN(4) == 0 {
		a.Max = map[string]backend.Limit{"L1": backend.MaxRuns(d.rnd.IntN(3))}
	}
	if d.rnd.IntN(6) == 0 {
		a.Outside = map[string]int{"L2": 1}
	}
	d.note("admit %+v", a)
	// memory admits on the lease token alone, so a run a claim settled
	// (a cancel left by a dead holder keeps its token) is admitted
	// there; sqlstore refuses with ErrLeaseLost. The call is not made on such a run.
	if row, err := d.mem.Get(ctx, workflow.RunRef{ID: id}); err == nil && row.Status != journal.RunRunning {
		d.note("  skipped: the run is %s", row.Status)
		return
	}
	x, ca, ea := d.mem.Admit(ctx, a)
	a.Lease = d.sqlLease(l)
	y, cb, eb := d.sql.Admit(ctx, a)
	d.changes("admit", ca, cb)
	if d.same("admit", ea, eb) && ea == nil {
		d.eq("admit", x, y)
		if !x {
			delete(d.leases, id) // given back queued
		}
	}
}

// deliver sends a signal.
func (d *diff) deliver(i int) {
	ctx := d.ctx
	id := d.anyID()
	sig := journal.Record{ID: "go", DeliveryID: fmt.Sprintf("s%d", i), Output: []byte(`1`), Codec: "json", At: d.clk.Now()}
	d.note("deliver %s", id)
	ca, ea := d.mem.Deliver(ctx, id, sig)
	cb, eb := d.sql.Deliver(ctx, id, sig)
	d.same("deliver", ea, eb)
	d.changes("deliver", ca, cb)
}

// cancel asks a run to stop.
func (d *diff) cancel() {
	ctx := d.ctx
	id := d.anyID()
	d.note("cancel %s", id)
	ca, ea := d.mem.Cancel(ctx, id)
	cb, eb := d.sql.Cancel(ctx, id)
	d.same("cancel", ea, eb)
	d.changes("cancel", ca, cb)
}

// resume starts a stopped run again.
func (d *diff) resume() {
	ctx := d.ctx
	id := d.anyID()
	d.note("resume %s", id)
	ca, ea := d.mem.Resume(ctx, id)
	cb, eb := d.sql.Resume(ctx, id)
	d.same("resume", ea, eb)
	d.changes("resume", ca, cb)
}

// advance moves the clock both backends read.
func (d *diff) advance() {
	dur := time.Duration(d.rnd.IntN(2500)) * time.Millisecond
	d.note("advance %v", dur)
	d.clk.Advance(dur)
}

// pause pauses a flow or a queue, or ends its pause.
func (d *diff) pause() {
	ctx := d.ctx
	tg := backend.PauseTarget{}
	if d.rnd.IntN(2) == 0 {
		tg.Flow = d.pick("a", "b")
	} else {
		tg.Queue = d.pick("", "q1")
	}
	p := d.rnd.IntN(2) == 0
	d.note("pause %+v %v", tg, p)
	d.same("pause", d.mem.SetPaused(ctx, tg, p), d.sql.SetPaused(ctx, tg, p))
	a, ea := d.mem.Paused(ctx)
	b, eb := d.sql.Paused(ctx)
	if d.same("paused", ea, eb) {
		d.eq("paused", a, b)
	}
}

// setLimit sets or lifts the cap of a limit.
func (d *diff) setLimit() {
	ctx := d.ctx
	k, l := d.pick("L1", "L2"), backend.MaxRuns(d.rnd.IntN(3))
	if d.rnd.IntN(4) == 0 {
		l = backend.NoLimit
	}
	d.note("setlimit %s %+v", k, l)
	d.same("setlimit", d.mem.SetLimit(ctx, k, l), d.sql.SetLimit(ctx, k, l))
}

// holding reads how many slots of a limit are taken.
func (d *diff) holding() {
	ctx := d.ctx
	k := d.pick("L1", "L2", "~sched")
	a, la, ea := d.mem.Holding(ctx, k)
	b, lb, eb := d.sql.Holding(ctx, k)
	if d.same("holding", ea, eb) {
		d.eq("holding "+k, [2]any{a, fmt.Sprint(la)}, [2]any{b, fmt.Sprint(lb)})
	}
}

// versions reads the counts of runs by version.
func (d *diff) versions() {
	ctx := d.ctx
	a, ea := d.mem.Versions(ctx)
	b, eb := d.sql.Versions(ctx)
	if d.same("versions", ea, eb) {
		d.eq("versions", a, b)
	}
}

// query lists runs.
func (d *diff) query() {
	ctx := d.ctx
	q := backend.RunQuery{Flow: d.pick("", "a"), Limit: d.rnd.IntN(4)}
	a, ea := d.mem.Query(ctx, q)
	b, eb := d.sql.Query(ctx, q)
	if d.same("query", ea, eb) {
		d.eq("query", norm(a), norm(b))
	}
}

// pruneAll prunes until nothing is left to prune.
func (d *diff) pruneAll() {
	ctx := d.ctx
	before, n := d.clk.Now().Add(-time.Duration(d.rnd.IntN(3))*time.Second), 1+d.rnd.IntN(3)
	var keys time.Time
	if d.rnd.IntN(2) == 0 {
		keys = before.Add(-time.Duration(d.rnd.IntN(4)) * time.Second)
	}
	d.note("prune %v %d keys %v", before, n, keys)
	// Which n runs one call takes is each backend's own order (memory by
	// id, sqlstore by end time), so the calls run until each
	// takes fewer than n: then both pruned the same set, and the totals
	// and every later read agree.
	total := func(p func(context.Context, backend.PruneRequest) (int, error)) (int, error) {
		sum := 0
		for range 10000 {
			k, err := p(ctx, backend.PruneRequest{Before: before, KeysBefore: keys, N: n})
			sum += k
			if err != nil {
				return sum, err
			}
			if k < n {
				break
			}
		}
		// sqlstore forgets up to n keys a call, memory all of them: a last call with room for all.
		k, err := p(ctx, backend.PruneRequest{Before: before, KeysBefore: keys, N: 10000})
		return sum + k, err
	}
	a, ea := total(d.mem.Prune)
	b, eb := total(d.sql.Prune)
	if d.same("prune", ea, eb) {
		d.eq("prune", a, b)
	}
}

// move takes a run to another version.
func (d *diff) move() {
	ctx := d.ctx
	id, v := d.anyID(), 1+d.rnd.IntN(2)
	d.note("move %s %d", id, v)
	d.same("move", d.mem.Move(ctx, id, v), d.sql.Move(ctx, id, v))
}

// cancelMatching cancels the runs of a query.
func (d *diff) cancelMatching() {
	ctx := d.ctx
	q := backend.RunQuery{Flow: d.pick("", "a", "b"), Limit: d.rnd.IntN(3)}
	d.note("cancel matching %+v", q)
	a, ca, ea := d.mem.CancelMatching(ctx, q)
	b, cb, eb := d.sql.CancelMatching(ctx, q)
	if d.same("cancel matching", ea, eb) {
		d.eq("cancel matching", a, b)
		d.changes("cancel matching", ca, cb)
	}
}

// flowVersion reads or changes which version a flow starts.
func (d *diff) flowVersion() {
	ctx := d.ctx
	f := d.pick("a", "b")
	cur, ea := d.mem.FlowVersion(ctx, backend.FlowVersionOp{Flow: f})
	if ea != nil {
		d.t.Fatal(ea)
	}
	o := backend.FlowVersionOp{Flow: f, Change: d.rnd.IntN(2) == 0, Rev: cur.Rev, Mode: backend.VersionMode(d.pick("fleet", "set")), Current: 1 + d.rnd.IntN(2), By: "ops", Reason: d.pick("", "why")}
	d.note("flow version %+v", o)
	a, ea := d.mem.FlowVersion(ctx, o)
	b, eb := d.sql.FlowVersion(ctx, o)
	for _, v := range []backend.FlowVersions{a, b} { // a renewal writes the time at most once a second here, always in memory
		for i := range v.Nodes {
			v.Nodes[i].Seen = time.Time{}
		}
	}
	if d.same("flow version", ea, eb) {
		d.eq("flow version", a, b)
	}
}

// operate takes a stopped run for an operator, and may give it back.
func (d *diff) operate() {
	ctx := d.ctx
	id := d.anyID()
	d.note("operator %s", id)
	a, ea := d.mem.AcquireForOperator(ctx, id)
	b, eb := d.sql.AcquireForOperator(ctx, id)
	if d.same("operator", ea, eb) && ea == nil {
		d.byOperator[id] = d.clk.Now().Add(5 * time.Minute)
		if s := (journal.Settlement{Run: id, Abandon: true}); d.rnd.IntN(2) == 0 {
			ca, ea := d.mem.Settle(ctx, a, s)
			cb, eb := d.sql.Settle(ctx, b, s)
			d.same("operator settle", ea, eb)
			d.changes("operator settle", ca, cb)
			delete(d.byOperator, id)
		}
	}
}

// schedule makes one random schedule call on both and compares every row.
func (d *diff) schedule() {
	ctx, now := d.ctx, d.clk.Now()
	name := d.pick("s1", "s2")
	switch d.rnd.IntN(4) {
	case 0, 1:
		row := backend.ScheduleRow{Hash: d.pick("h1", "h2"), Next: now.Add(time.Duration(d.rnd.IntN(4)-1) * time.Second),
			Def: workflow.ScheduleDef{Flow: "a", Name: name, Spec: cron.Spec{Expr: "* * * * *"}, Revision: d.rnd.IntN(3)}}
		op := d.rnd.IntN(2) == 0
		d.note("put schedule %+v by operator %v", row, op)
		d.same("put schedule", d.mem.PutSchedule(ctx, row, op), d.sql.PutSchedule(ctx, row, op))
	case 2:
		d.note("delete schedule %s", name)
		d.same("delete schedule", d.mem.DeleteSchedule(ctx, "a", name), d.sql.DeleteSchedule(ctx, "a", name))
	default:
		off := []string{"s1", "s2"}[d.next%2] // no draw: a new one would change every seed
		d.pauseSchedule(off, true)
		d.fireDue() // without the paused one
		d.pauseSchedule(off, false)
		if rows := d.fireDue(); len(rows) > 0 {
			r := rows[0]
			d.note("advance schedule %s", r.Def.Name)
			a, ea := d.mem.Advance(ctx, r, now.Add(time.Second), r.Next, "tick")
			b, eb := d.sql.Advance(ctx, r, now.Add(time.Second), r.Next, "tick")
			if d.same("advance", ea, eb) {
				d.eq("advance", a, b)
				if a {
					d.wasAccepted("a schedule advanced")
				}
			}
		}
	}
	a, ea := d.mem.ListSchedules(ctx)
	b, eb := d.sql.ListSchedules(ctx)
	if d.same("schedules", ea, eb) {
		d.eq("schedules", a, b)
	}
}

func (d *diff) pauseSchedule(name string, on bool) {
	d.note("pause schedule %s %v", name, on)
	d.same("pause schedule", d.mem.SetSchedulePaused(d.ctx, "a", name, on), d.sql.SetSchedulePaused(d.ctx, "a", name, on))
}

// fireDue are the schedules that are due, in the order both stores give them.
func (d *diff) fireDue() []backend.ScheduleRow {
	a, ea := d.mem.FireDue(d.ctx, 2)
	b, eb := d.sql.FireDue(d.ctx, 2)
	if d.same("due schedules", ea, eb) {
		d.eq("due schedules", a, b)
	}
	return a
}

// reclaims reports whether a claim now may take a run whose lease ended
// (a running run, or one an operator held). The memory backend orders such
// a run by its due time, the SQL claim index by the lease's end, so the test then claims every
// candidate and compares the sets.
func (d *diff) reclaims() bool {
	now := d.clk.Now()
	for id, until := range d.byOperator {
		if !until.After(now) {
			return true
		}
		_ = id
	}
	page, _ := d.mem.Query(d.ctx, backend.RunQuery{Statuses: []workflow.RunStatus{journal.RunRunning}})
	for _, r := range page.Runs {
		if !r.LeaseEnd.After(now) {
			return true
		}
	}
	return false
}

func sortClaims(cs []backend.Claimed) {
	sort.Slice(cs, func(i, j int) bool { return cs[i].Row.ID < cs[j].Row.ID })
}

// changes compares the status changes both answered, in any order.
func (d *diff) changes(what string, a, b []journal.Change) {
	d.t.Helper()
	for _, cs := range [][]journal.Change{a, b} {
		sort.Slice(cs, func(i, j int) bool { return cs[i].Run < cs[j].Run })
	}
	if len(a) > 0 || len(b) > 0 {
		d.eq("the changes of "+what, a, b)
	}
}

func (d *diff) note(f string, args ...any) {
	d.log = append(d.log, fmt.Sprintf("%v ", d.clk.Now().Format("15:04:05.000"))+fmt.Sprintf(f, args...))
}

// rows compares every run's row on both backends.
func (d *diff) rows() {
	for _, id := range d.ids {
		a, ea := d.mem.Get(d.ctx, workflow.RunRef{ID: id})
		b, eb := d.sql.Get(d.ctx, workflow.RunRef{ID: id})
		if d.same("get "+string(id), ea, eb) && ea == nil {
			d.eq("row "+string(id), norm(a), norm(b))
		}
		if d.t.Failed() {
			return
		}
	}
	for _, k := range []string{"k1", "k2", "k3"} {
		for _, f := range []string{"a", "b"} {
			ref := workflow.RunRef{Flow: f, Key: k}
			a, ea := d.mem.Get(d.ctx, ref)
			b, eb := d.sql.Get(d.ctx, ref)
			if d.same("get "+f+"/"+k, ea, eb) && ea == nil {
				d.eq("row "+f+"/"+k, norm(a), norm(b))
			}
		}
	}
}

var sentinels = []error{journal.ErrLeaseLost, journal.ErrNotFound, journal.ErrRunEnded, journal.ErrMisuse, journal.ErrExists,
	journal.ErrKeyConflict, journal.ErrPinned, journal.ErrUnsupported}

func class(err error) string {
	if err == nil {
		return "nil"
	}
	var out []string
	for _, s := range sentinels {
		if errors.Is(err, s) {
			out = append(out, s.Error())
		}
	}
	if len(out) == 0 {
		return "other: " + err.Error()
	}
	return strings.Join(out, "|")
}

func (d *diff) known(id workflow.RunID) bool {
	for _, x := range d.ids {
		if x == id {
			return true
		}
	}
	return false
}

// same reports whether both errors are of one class; it fails the test
// when not.
func (d *diff) same(what string, a, b error) bool {
	d.t.Helper()
	if ca, cb := class(a), class(b); ca != cb {
		d.t.Errorf("%s: memory %v (%s), sql %v (%s)", what, a, ca, b, cb)
		return false
	}
	if a == nil {
		d.wasAccepted(what)
	}
	return true
}

func (d *diff) eq(what string, a, b any) {
	d.t.Helper()
	ja, jb := norm(a), norm(b)
	if !reflect.DeepEqual(ja, jb) {
		x, _ := json.Marshal(ja)
		y, _ := json.Marshal(jb)
		d.t.Errorf("%s differs:\nmemory %s\nsql    %s", what, x, y)
	}
}

// norm is v as JSON values with empty ones dropped, so a nil and an empty
// map, slice or time compare equal.
func norm(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("unmarshalable %T: %v", v, err)
	}
	var x any
	_ = json.Unmarshal(b, &x)
	return prune(x)
}

func prune(x any) any {
	switch v := x.(type) {
	case map[string]any:
		for k, e := range v {
			if e = prune(e); empty(e) {
				delete(v, k)
			} else {
				v[k] = e
			}
		}
		return v
	case []any:
		for i := range v {
			v[i] = prune(v[i])
		}
		if len(v) == 0 {
			return nil
		}
		return v
	}
	return x
}

func empty(x any) bool {
	switch v := x.(type) {
	case nil:
		return true
	case string:
		return v == "" || v == "0001-01-01T00:00:00Z"
	case float64:
		return v == 0
	case bool:
		return !v
	case map[string]any:
		return len(v) == 0
	}
	return false
}

// dump logs the SQL store's limit tables and run columns, to find where a
// failing seed's state went apart (WFTEST_DIFF_DUMP=1, SQLite).
func (d *diff) dump() {
	db := d.sql.Store().DB()
	for _, q := range []string{"SELECT * FROM %slimits", "SELECT * FROM %srun_limits", "SELECT id, status, paused, blocked, wake_at, claim_at, due_at, lease_until, token, holds FROM %sruns"} {
		rows, err := db.QueryContext(d.ctx, fmt.Sprintf(q, sqlstore.DefaultTablePrefix))
		if err != nil {
			d.t.Logf("dump: %v", err)
			continue
		}
		cols, _ := rows.Columns()
		out := []string{strings.Join(cols, " | ")}
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			_ = rows.Scan(ptrs...)
			line := make([]string, len(vals))
			for i, v := range vals {
				if b, ok := v.([]byte); ok {
					v = string(b)
				}
				line[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(line, " | "))
		}
		rows.Close()
		d.t.Logf("%s\n%s", q, strings.Join(out, "\n"))
	}
}
