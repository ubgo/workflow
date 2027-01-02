package enginetest_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestForwardDifferential makes random families of runs, up to four levels
// deep, whose calls charge and give back, on the memory backend and on the SQL
// one, and asks both the forward rule in each way it is asked: a reset, a
// resume, a child started again. Every answer, with the whole list of a
// refusal, and every run's whole view must be the same. The rule itself is one piece of
// code for both sides (package journal), so a fault in it is not seen here: what is
// compared is the history each store loads for it, and what it saves of the answer.
//
// WFTEST_FWD_SEEDS (default 16) and WFTEST_FWD_STEPS (default 250) set its size.
func TestForwardDifferential(t *testing.T) {
	seeds, steps, first := envInt("WFTEST_FWD_SEEDS", 16), envInt("WFTEST_FWD_STEPS", 250), envInt("WFTEST_FWD_FIRST", 0)
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		n := seeds
		if e.Name != "sqlite" {
			n = max(seeds/3, 1)
		}
		ran, count := 0, map[string]int{}
		for seed := first; seed < first+n; seed++ {
			t.Run(strconv.Itoa(seed), func(t *testing.T) {
				ran++
				clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
				loc := e.Loc(t)
				open := func() *sqlstore.Backend { return e.Open(t, loc, sqlstore.WithClock(clk)).Backend() }
				d := &fdiff{diff: &diff{t: t, ctx: context.Background(), rnd: rand.New(rand.NewPCG(uint64(seed), 11)), clk: clk,
					mem: memory.New(memory.WithClock(clk)), sql: open(), leases: map[workflow.RunID]journal.Lease{}, inSQL: map[journal.Lease]journal.Lease{}}, begun: map[workflow.RunID]journal.Begun{}, depth: map[workflow.RunID]int{}, count: count}
				for i := range steps {
					d.step(i)
					if i%60 == 59 {
						_ = d.sql.Store().DB().Close()
						d.sql = open()
					}
					d.views()
					if t.Failed() {
						t.Logf("seed %d step %d:\n%s", seed, i, strings.Join(d.log, "\n"))
						return
					}
				}
			})
		}
		t.Logf("%s: %v", e.Name, count)
		if n >= 16 && ran == n && steps >= 250 {
			cameUp(t, count, "plan forward", "reset forward", "again", "reset ok", "resume ok", "start ok")
		}
	})
}

type fdiff struct {
	*diff
	begun map[workflow.RunID]journal.Begun
	depth map[workflow.RunID]int
	count map[string]int
}

func (d *fdiff) same(what string, a, b error) bool {
	d.t.Helper()
	d.count[what]++
	var fa, fb *journal.ForwardError
	errors.As(a, &fa)
	errors.As(b, &fb)
	if fa != nil {
		d.count[what+" forward"]++
		if strings.Contains(fa.Error(), "above this one") {
			d.count[what+" above"]++
		}
	} else if a != nil {
		d.count[what+" refused"]++
	} else if b == nil {
		d.count[what+" ok"]++
	}
	if (fa == nil) != (fb == nil) || fa != nil && fa.Error() != fb.Error() {
		d.t.Errorf("%s: memory %v\nsql %v", what, a, b)
		return false
	}
	if fa != nil {
		d.eq(what+" effects", fa.Effects, fb.Effects)
	}
	d.note("  -> %.200v", a)
	return d.diff.same(what, a, b)
}

func (d *fdiff) view(id workflow.RunID) journal.View {
	v, err := d.mem.View(d.ctx, id)
	if err != nil && !errors.Is(err, journal.ErrNotFound) {
		d.t.Fatal(err)
	}
	return v
}

func (d *fdiff) views() {
	for _, id := range d.ids {
		a, ea := d.mem.View(d.ctx, id)
		b, eb := d.sql.View(d.ctx, id)
		if d.diff.same("view "+string(id), ea, eb) && ea == nil {
			d.eq("view "+string(id), a, b)
		}
		ra, ea := d.mem.Get(d.ctx, workflow.RunRef{ID: id})
		rb, eb := d.sql.Get(d.ctx, workflow.RunRef{ID: id})
		if d.diff.same("get "+string(id), ea, eb) && ea == nil {
			d.eq("row "+string(id), ra, rb)
		}
	}
}

// held is a run a pass of ours holds.
func (d *fdiff) held() (workflow.RunID, bool) {
	var ids []workflow.RunID
	for _, id := range d.ids {
		if _, ok := d.leases[id]; ok {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return "", false
	}
	return ids[d.rnd.IntN(len(ids))], true
}

// stopped is a run that failed or changed, or any one.
func (d *fdiff) stopped() workflow.RunID {
	var ids []workflow.RunID
	for _, id := range d.ids {
		if s := d.view(id).Status; s == journal.RunFailed || s == journal.RunChanged {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 || d.chance(10) {
		return d.anyID()
	}
	return ids[d.rnd.IntN(len(ids))]
}

func (d *fdiff) chance(n int) bool { return d.rnd.IntN(n) == 0 }

// step makes one random call on both backends and compares.
func (d *fdiff) step(i int) {
	if len(d.ids) == 0 {
		d.rnd.IntN(100) // as many draws as any other step
		d.create()
		return
	}
	// a call of a run a pass of ours holds, when there is one
	leased := func(f func(workflow.RunID)) func(int) {
		return func(int) {
			if id, ok := d.held(); ok {
				f(id)
			}
		}
	}
	plain := func(f func()) func(int) { return func(int) { f() } }
	oneOf(d.rnd, i, []op{
		{3, "create", plain(d.create)},
		{17, "claim", plain(d.claim)},
		{22, "effect", leased(d.effect)},
		{16, "child", leased(d.child)},
		{14, "settle", leased(func(id workflow.RunID) { d.settle(id, i) })},
		{14, "reset", plain(d.resetOne)},
		{6, "resume", plain(d.resume)},
		{2, "cancel", plain(d.cancel)},
		{2, "deliver", d.deliver},
		{1, "prune", plain(d.prune)},
		{3, "advance", plain(d.advance)},
	})
}

// create makes one run.
func (d *fdiff) create() {
	ctx := d.ctx
	d.next++
	id := workflow.RunID(fmt.Sprintf("r%03d", d.next))
	nr := backend.NewRun{ID: id, Instance: "i" + string(id), Flow: "a", Version: 1, Input: []byte(`1`), InputFP: "f", Codec: "json"}
	if d.chance(2) {
		nr.Key = "k" + string(id)
	}
	d.note("create %s", id)
	a, ea := d.mem.Create(ctx, nr)
	b, eb := d.sql.Create(ctx, nr)
	if d.same("create", ea, eb) {
		d.eq("create", a, b)
		d.ids = append(d.ids, id)
	}
}

// claim leases every run that can be taken, and notes what each begins with.
func (d *fdiff) claim() {
	ctx := d.ctx
	lease := time.Hour
	if d.chance(12) {
		lease = time.Second
	}
	req := backend.ClaimRequest{Node: "n", Max: 1000, Lease: lease, Flows: map[string]backend.ServedFlow{"a": {Versions: []backend.ServedVersion{{Version: 1, ContinueFrom: 1}}}}}
	d.note("claim")
	a, ca, ea := d.mem.Claim(ctx, req)
	b, cb, eb := d.sql.Claim(ctx, req)
	for range 4 { // SQL ends a dead run that another end just asked to stop at the next claim, memory at this one
		none := req
		none.Max = 0
		_, x, _ := d.mem.Claim(ctx, none)
		_, y, _ := d.sql.Claim(ctx, none)
		ca, cb = append(ca, x...), append(cb, y...)
	}
	d.changes("claim", ca, cb)
	if d.same("claim", ea, eb) && ea == nil {
		sortClaims(a)
		sortClaims(b)
		d.eq("claim", claimed(a), claimed(b))
		d.took(a, b)
		for _, c := range a {
			d.begun[c.Row.ID] = c.Begun
			if len(c.Begun.Owed) > 0 {
				d.count["owed"]++
			}
			d.note("  took %s a%d owed %d", c.Row.ID, c.Begun.Attempt, len(c.Begun.Owed))
		}
	}
}

// resetOne resets a stopped run, or any.
func (d *fdiff) resetOne() {
	id := d.anyID()
	if d.chance(2) {
		id = d.stopped()
	}
	d.reset(id)
}

// resume starts a stopped run again.
func (d *fdiff) resume() {
	ctx := d.ctx
	id := d.stopped()
	d.note("resume %s", id)
	ca, ea := d.mem.Resume(ctx, id)
	cb, eb := d.sql.Resume(ctx, id)
	d.same("resume", ea, eb)
	d.changes("resume", ca, cb)
}

// cancel asks a run to stop.
func (d *fdiff) cancel() {
	ctx := d.ctx
	id := d.anyID()
	d.note("cancel %s", id)
	ca, ea := d.mem.Cancel(ctx, id)
	cb, eb := d.sql.Cancel(ctx, id)
	d.same("cancel", ea, eb)
	d.changes("cancel", ca, cb)
}

// deliver sends a signal.
func (d *fdiff) deliver(i int) {
	ctx := d.ctx
	id := d.anyID()
	sig := journal.Record{ID: "go", DeliveryID: fmt.Sprintf("s%d", i), Output: []byte(`1`), Codec: "json"}
	d.note("deliver %s", id)
	ca, ea := d.mem.Deliver(ctx, id, sig)
	cb, eb := d.sql.Deliver(ctx, id, sig)
	d.same("deliver", ea, eb)
	d.changes("deliver", ca, cb)
}

// prune forgets every ended run, now and then.
func (d *fdiff) prune() {
	ctx := d.ctx
	if !d.chance(3) {
		d.advance()
		return
	}
	d.note("prune")
	req := backend.PruneRequest{Before: d.clk.Now(), N: 1000}
	a, ea := d.mem.Prune(ctx, req)
	b, eb := d.sql.Prune(ctx, req)
	if d.same("prune", ea, eb) {
		d.eq("prune", a, b)
	}
}

// advance moves the clock both backends read.
func (d *fdiff) advance() {
	d.clk.Advance(time.Duration(d.rnd.IntN(3)) * time.Second)
}

func (d *fdiff) put(id workflow.RunID, r journal.Record) bool {
	d.note("put %s %s %s %s definite %v keyed %v undoes %q", id, r.Key, r.Kind, r.Status, r.Definite, r.Keyed, r.Compensates)
	ea := d.mem.Put(d.ctx, id, d.leases[id], r)
	eb := d.sql.Put(d.ctx, id, d.sqlLease(d.leases[id]), r)
	return d.same("put", ea, eb) && ea == nil
}

// effect makes a call of a run, or goes on with one: its next answer.
func (d *fdiff) effect(id workflow.RunID) {
	v, b := d.view(id), d.begun[id]
	if d.chance(5) {
		if c := d.rnd.IntN(3); c == 0 {
			r := journal.Record{Key: "e#0", ID: "e", Kind: journal.KindEvent, Status: journal.StatusDone, Definite: true, Attempt: b.Attempt}
			d.put(id, r)
			return
		}
	}
	name := d.pick("pay", "ship", "back", "void")
	key := name + "#0"
	r := journal.Record{Key: key, ID: name, Kind: journal.KindDo, Action: name, Attempt: b.Attempt, Started: d.clk.Now(), Keyed: d.rnd.IntN(4) != 0, ReadOnly: d.chance(10), NoEffect: d.chance(12)}
	if i := slices.IndexFunc(v.Records, func(x journal.Record) bool { return x.Key == key }); i >= 0 {
		if r = v.Records[i]; r.Finished() {
			return
		}
	} else {
		if d.chance(8) {
			r.Kind, r.Keyed = journal.KindRun, false
		} else if !d.chance(12) {
			r.Request = fmt.Sprintf("%s/%s~h%s#0", b.Instance, name, d.pick("1", "1", "2"))
		}
		if name == "back" || name == "void" {
			var of []string
			for _, x := range v.Records {
				if x.Compensates == "" && (x.Kind == journal.KindDo || x.Kind == journal.KindRun || x.Kind == journal.KindCall) {
					of = append(of, x.Key)
				}
			}
			if len(of) == 0 {
				return
			}
			r.Compensates = d.pick(of...)
		}
	}
	switch d.rnd.IntN(7) {
	case 0:
		r.Status, r.Definite = journal.StatusFailed, true
	case 1:
		r.Status, r.Definite = journal.StatusFailed, false
	case 2:
		r.Status, r.Unsure = journal.StatusRunning, d.chance(3)
	default:
		r.Status, r.Definite = journal.StatusDone, true
	}
	d.put(id, r)
}

// child makes a Call or a Spawn, or asks for one again.
func (d *fdiff) child(id workflow.RunID) {
	v, b := d.view(id), d.begun[id]
	if d.depth[id] >= 3 {
		return
	}
	name := d.pick("kid", "kid", "undo", "many")
	key, size := name+"#0", 0
	if name == "many" {
		size = 2
	}
	i := slices.IndexFunc(v.Records, func(x journal.Record) bool { return x.Key == key })
	r := journal.Record{Key: key, ID: name, Kind: journal.KindCall, Action: "a", Status: journal.StatusRunning, Attempt: b.Attempt, Started: d.clk.Now()}
	in := d.pick("1", "1", "2")
	if i >= 0 {
		if r = v.Records[i]; r.Finished() {
			return
		}
		in = r.InputFP
	} else {
		r.InputFP = in
		r.Detached = d.chance(6)
		if size > 0 {
			r.Kind = journal.KindSpawn
		} else {
			r.Request = fmt.Sprintf("%s/%s~h%s#0", b.Instance, name, in)
			r.Child = journal.WithDecline(r.Request, b.Declines[r.Request])
		}
		if name == "undo" {
			var of []string
			for _, x := range v.Records {
				if x.Compensates == "" && (x.Kind == journal.KindDo || x.Kind == journal.KindRun || x.Kind == journal.KindCall) {
					of = append(of, x.Key)
				}
			}
			if len(of) == 0 {
				return
			}
			r.Compensates = d.pick(of...)
		}
		if !d.put(id, r) {
			return
		}
	}
	var runs []backend.NewRun
	for x := range max(size, 1) {
		identity := r.Request
		if size > 0 {
			identity = fmt.Sprintf("%s/%s/h%s%d#0", b.Instance, name, in, x)
		}
		d.next++
		kid := workflow.RunID(fmt.Sprintf("r%03d", d.next))
		runs = append(runs, backend.NewRun{ID: kid, Instance: "i" + string(kid), Flow: "a", Version: 1, Input: []byte(in), InputFP: in, Codec: "json",
			Key: journal.WithDecline(identity, b.Declines[identity]), LibraryKey: true, MadeBy: id, ParentLease: d.leases[id], KeepDone: b.KeepDone, DropSignals: b.DropSignals,
			Parent: &journal.Parent{Run: id, Identity: identity, Index: x, Size: size, Detached: r.Detached,
				Address: journal.Address{Instance: b.Instance, Attempt: r.Attempt, Key: key}.String()}})
	}
	if d.chance(15) {
		runs[0].Refused = &journal.SavedError{Msg: "refused"}
	}
	d.note("start %s of %s: %s", key, id, runs[0].ID)
	x, ea := d.mem.Create(d.ctx, runs...)
	for i := range runs {
		runs[i].ParentLease = d.sqlLease(runs[i].ParentLease)
	}
	y, eb := d.sql.Create(d.ctx, runs...)
	if !d.same("start", ea, eb) || ea != nil {
		return
	}
	d.eq("start", x, y)
	for _, c := range x {
		if c.Existing {
			d.count["again"]++
		}
		if c.ID != "" && !slices.Contains(d.ids, c.ID) {
			d.ids, d.depth[c.ID] = append(d.ids, c.ID), d.depth[id]+1
		}
	}
}

func (d *fdiff) settle(id workflow.RunID, i int) {
	v := d.view(id)
	for _, r := range v.Records { // a parent takes the end of its call
		if r.Kind != journal.KindCall || r.Finished() || !d.chance(2) {
			continue
		}
		end := journal.Address{Instance: v.Instance, Attempt: r.Attempt, Key: r.Key}.EndSignal()
		for _, s := range v.Records {
			if s.Kind == journal.KindSignal && s.ID == end {
				r.Took, r.Status, r.Definite = s.Key, journal.StatusFailed, d.chance(3)
				if strings.Contains(string(s.Output), `"done"`) {
					r.Status, r.Definite = journal.StatusDone, true
				}
				d.put(id, r)
				break
			}
		}
	}
	s := journal.Settlement{Run: id, BodyKeyed: d.chance(2)}
	switch d.rnd.IntN(9) {
	case 0, 1:
		s.Status, s.Output, s.Codec = journal.RunDone, []byte(`"ok"`), "json"
	case 2, 3, 4:
		s.Status, s.Err, s.BodyDefinite = journal.RunFailed, &journal.SavedError{Msg: "boom"}, d.chance(2)
	case 5:
		s.Status, s.Err = journal.RunChanged, &journal.SavedError{Msg: "other", Code: d.pick("changed", "changed+"+journal.CodeUnsettled)}
	case 6:
		s.Status = journal.RunWaiting
		for _, r := range v.Records {
			if r.Kind == journal.KindCall && !r.Finished() {
				s.Waits = append(s.Waits, journal.Waiting{Kind: journal.KindCall, Key: r.Key, Child: r.Child, Signal: journal.Address{Instance: v.Instance, Attempt: r.Attempt, Key: r.Key}.EndSignal()})
			}
		}
		if len(s.Waits) == 0 {
			s.Waits = []journal.Waiting{{Kind: journal.KindWait, Key: "w#0", Signal: "go"}}
		}
		s.DueAt = d.clk.Now().Add(time.Duration(d.rnd.IntN(4)) * time.Second)
	case 7:
		s.Abandon = true
	default:
		s.Status, s.Continue = journal.RunQueued, &journal.Continue{Input: []byte(`2`), Codec: "json", Instance: fmt.Sprintf("c%d", i)}
	}
	d.note("settle %s %s abandon %v continue %v", id, s.Status, s.Abandon, s.Continue != nil)
	ca, ea := d.mem.Settle(d.ctx, d.leases[id], s)
	cb, eb := d.sql.Settle(d.ctx, d.sqlLease(d.leases[id]), s)
	d.same("settle", ea, eb)
	d.changes("settle", ca, cb)
	delete(d.leases, id)
}

func (d *fdiff) reset(id workflow.RunID) {
	v := d.view(id)
	keys := []string{journal.FromStart, journal.FromBody}
	var calls []string
	for _, r := range v.Records {
		if r.RunsOrWaits() && r.Kind != journal.KindSignal {
			keys, calls = append(keys, r.Key, r.Key), append(calls, r.Key)
		}
	}
	req := journal.ResetRequest{From: d.pick(keys...), KeepDone: d.chance(3), DropSignals: d.chance(4)}
	if len(calls) > 0 && d.chance(3) {
		req.NextKey = []string{d.pick(calls...)}
	}
	d.note("reset %s %+v", id, req)
	pa, ea := journal.PlanReset(v, req, func(r workflow.RunID) (journal.View, error) { return d.mem.View(d.ctx, r) })
	sv, err := d.sql.View(d.ctx, id)
	if err != nil {
		sv = journal.View{}
	}
	pb, eb := journal.PlanReset(sv, req, func(r workflow.RunID) (journal.View, error) { return d.sql.View(d.ctx, r) })
	if d.same("plan", ea, eb) && ea == nil {
		d.eq("plan", pa, pb)
	}
	la, ea := d.mem.AcquireForOperator(d.ctx, id)
	lb, eb := d.sql.AcquireForOperator(d.ctx, id)
	if !d.diff.same("operator", ea, eb) || ea != nil {
		return
	}
	ca, ea := d.mem.Reset(d.ctx, id, la, req)
	cb, eb := d.sql.Reset(d.ctx, id, lb, req)
	ok := d.same("reset", ea, eb)
	d.changes("reset", ca, cb)
	if ok && ea != nil {
		s := journal.Settlement{Run: id, Abandon: true}
		_, ea := d.mem.Settle(d.ctx, la, s)
		_, eb := d.sql.Settle(d.ctx, lb, s)
		d.diff.same("give back", ea, eb)
	}
}
