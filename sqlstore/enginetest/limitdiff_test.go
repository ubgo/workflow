package enginetest_test

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestTheSameWaiterGetsTheSlot: who is offered a free slot is written once in memory
// and once in SQL. Runs of one to three keys of four, whose keys change at each of
// their stages, go through both on one seed, and every claim and every admission must
// answer the same, in the same order. TestDifferential makes every kind of call, so
// few of its runs wait for a slot; here most do. In the end every run ends.
func TestTheSameWaiterGetsTheSlot(t *testing.T) {
	seeds, steps := envInt("WFTEST_DIFF_SEEDS", 30), envInt("WFTEST_DIFF_STEPS", 200)
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		n := seeds
		if e.Name != "sqlite" {
			n = max(seeds/3, 1)
		}
		refused, admitted := 0, 0
		for seed := range n {
			t.Run(strconv.Itoa(seed), func(t *testing.T) {
				d := &slotDiff{diff: newDiff(t, e, uint64(seed)), keys: map[workflow.RunID][]journal.LimitKey{}}
				defer func() {
					refused, admitted = refused+d.refused, admitted+d.admitted
					if t.Failed() {
						t.Logf("seed %d; the calls:\n%s", seed, strings.Join(d.log, "\n"))
					}
				}()
				for i := range steps {
					oneOf(d.rnd, i, d.calls())
					if i%25 == 24 { // each claim and admission is compared at once, and a row that differs shows in one
						d.rows()
						d.caps()
					}
					if t.Failed() {
						return
					}
				}
				d.drain()
			})
		}
		t.Logf("%s: %d admissions, %d refusals", e.Name, admitted, refused)
		if refused < n {
			t.Errorf("%d refusals in %d seeds: almost no run waited, so this compares nothing", refused, n)
		}
	})
}

// slotDiff is a diff whose calls are about slots alone.
type slotDiff struct {
	*diff
	keys              map[workflow.RunID][]journal.LimitKey // of the run's stage, until it ends
	refused, admitted int
	draining          bool
}

func (d *slotDiff) calls() []op {
	return []op{
		{20, "create", func(int) { d.create() }},
		{40, "claim", func(int) { d.claim(1 + d.rnd.IntN(3)) }},
		{30, "settle", d.settle},
		{6, "advance", func(int) { d.clk.Advance(time.Duration(d.rnd.IntN(1500)) * time.Millisecond) }},
		{4, "setLimit", func(int) { d.setLimit(d.pick("a", "b", "c", "d"), backend.MaxRuns(d.rnd.IntN(3))) }},
		{2, "lift", func(int) { d.setLimit(d.pick("a", "b", "c", "d"), backend.NoLimit) }},
		{3, "pause", func(int) { d.pause(d.pick("", "q1"), d.rnd.IntN(2) == 0) }},
	}
}

// caps compares how many runs count against each key, and its maximum.
func (d *slotDiff) caps() {
	for _, k := range []string{"a", "b", "c", "d"} {
		a, la, ea := d.mem.Holding(d.ctx, k)
		b, lb, eb := d.sql.Holding(d.ctx, k)
		if d.same("holding", ea, eb) {
			d.eq("holding "+k, [2]any{a, fmt.Sprint(la)}, [2]any{b, fmt.Sprint(lb)})
		}
	}
}

// draw gives the run the keys of its next stage.
func (d *slotDiff) draw(id workflow.RunID) {
	var keys []journal.LimitKey
	for _, k := range d.rnd.Perm(4)[:1+d.rnd.IntN(3)] {
		keys = append(keys, journal.LimitKey{Key: string(rune('a' + k)), Max: 1 + k/3, ReleaseWhileWaiting: d.rnd.IntN(3) == 0})
	}
	d.keys[id] = keys
}

func (d *slotDiff) create() {
	d.next++
	id := workflow.RunID(fmt.Sprintf("r%04d", d.next))
	d.draw(id)
	nr := backend.NewRun{ID: id, Instance: "i" + string(id), Flow: d.pick("a", "b"), Input: []byte(`1`), InputFP: "1", Codec: "json",
		Queue: d.pick("", "", "q1"), Priority: d.rnd.IntN(2), Version: 1}
	if d.rnd.IntN(2) == 0 { // the other half names its keys at its first admission
		nr.Limits = d.keys[id]
		if d.rnd.IntN(4) == 0 { // its code is of another release
			nr.Limits = slices.Clone(nr.Limits)
			for i := range nr.Limits {
				nr.Limits[i].SkipWhenFull, nr.Limits[i].Max = true, d.rnd.IntN(4)
			}
		}
	}
	d.note("create %+v", nr)
	a, ea := d.mem.Create(d.ctx, nr)
	b, eb := d.sql.Create(d.ctx, nr)
	if d.same("create", ea, eb) && ea == nil {
		d.eq("create", a, b)
		d.ids = append(d.ids, id)
	}
	d.clk.Advance(time.Millisecond)
}

// claim takes runs and asks for the slots of each. The leases last longer than the
// test: runs whose lease is over come back in another order in memory than in SQL.
func (d *slotDiff) claim(n int) (took int) {
	one := []backend.ServedVersion{{Version: 1}}
	req := backend.ClaimRequest{Node: "n1", Max: n, Lease: 1000 * time.Hour,
		Flows: map[string]backend.ServedFlow{"a": {Versions: one}, "b": {Versions: one}}}
	d.note("claim %d", n)
	a, ca, ea := d.mem.Claim(d.ctx, req)
	b, cb, eb := d.sql.Claim(d.ctx, req)
	d.changes("claim", ca, cb)
	if !d.same("claim", ea, eb) || ea != nil {
		return 0
	}
	d.eq("claim", claimed(a), claimed(b))
	if d.t.Failed() {
		return 0
	}
	d.took(a, b)
	for _, c := range a {
		d.admit(c.Row.ID)
	}
	return len(a)
}

func (d *slotDiff) admit(id workflow.RunID) {
	ask := backend.Admission{Run: id, Lease: d.leases[id], Keys: d.keys[id]}
	if !d.draining { // a run whose time is over is ended by the engine; here it would only ask, again and again
		ask.Timeout = time.Duration(d.rnd.IntN(4)) * time.Second
		if d.rnd.IntN(4) == 0 {
			ask.RecheckAt = d.clk.Now().Add(time.Duration(d.rnd.IntN(3000)) * time.Millisecond)
		}
	}
	if !d.draining && d.rnd.IntN(8) == 0 {
		ask.Max = map[string]backend.Limit{ask.Keys[0].Key: backend.MaxRuns(d.rnd.IntN(3))}
	}
	d.note("admit %s %+v max %v timeout %v recheck %v", id, ask.Keys, ask.Max, ask.Timeout, ask.RecheckAt)
	x, ca, ea := d.mem.Admit(d.ctx, ask)
	ask.Lease = d.sqlLease(ask.Lease)
	y, cb, eb := d.sql.Admit(d.ctx, ask)
	d.changes("admit", ca, cb)
	if !d.same("admit", ea, eb) || ea != nil {
		return
	}
	d.eq("admit", x, y)
	if x {
		d.admitted++
		return
	}
	d.refused++
	delete(d.leases, id)
}

// settle ends a pass: with the run, or with its stage.
func (d *slotDiff) settle(i int) {
	id := d.anyLeased()
	if id == "" {
		return
	}
	s := journal.Settlement{Status: journal.RunDone, Output: []byte(`1`), Codec: "json"}
	switch d.rnd.IntN(4) {
	case 0:
		s = journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`2`), Codec: "json", Instance: fmt.Sprintf("c%d", i)}}
	case 1:
		s = journal.Settlement{Status: journal.RunWaiting, DueAt: d.clk.Now().Add(time.Duration(d.rnd.IntN(2)) * time.Second)}
	}
	d.end(id, s)
	d.draw(id)
}

func (d *slotDiff) end(id workflow.RunID, s journal.Settlement) {
	s.Run = id
	d.note("settle %s %s", id, s.Status)
	ca, ea := d.mem.Settle(d.ctx, d.leases[id], s)
	cb, eb := d.sql.Settle(d.ctx, d.sqlLease(d.leases[id]), s)
	d.changes("settle", ca, cb)
	d.same("settle", ea, eb)
	if ea != nil {
		d.t.Errorf("settle %s: %v", id, ea)
	}
	delete(d.leases, id)
}

// anyLeased is one of the runs in a pass, "" for none.
func (d *slotDiff) anyLeased() workflow.RunID {
	var held []workflow.RunID
	for _, id := range d.ids {
		if _, ok := d.leases[id]; ok {
			held = append(held, id)
		}
	}
	if len(held) == 0 {
		return ""
	}
	return held[d.rnd.IntN(len(held))]
}

func (d *slotDiff) setLimit(key string, l backend.Limit) {
	d.note("limit %s %+v", key, l)
	d.same("set limit", d.mem.SetLimit(d.ctx, key, l), d.sql.SetLimit(d.ctx, key, l))
}

func (d *slotDiff) pause(queue string, on bool) {
	d.note("pause %q %v", queue, on)
	target := backend.PauseTarget{Queue: queue}
	d.same("pause", d.mem.SetPaused(d.ctx, target, on), d.sql.SetPaused(d.ctx, target, on))
}

// drain opens what is closed and lets every run end, still the same on both.
func (d *slotDiff) drain() {
	d.draining = true
	for _, k := range []string{"a", "b", "c", "d"} {
		d.setLimit(k, backend.MaxRuns(1))
	}
	d.pause("", false)
	d.pause("q1", false)
	d.clk.Advance(time.Minute) // every wait is over
	for range 4 * len(d.ids) {
		took := d.claim(3)
		if d.t.Failed() {
			return
		}
		id := d.anyLeased()
		if id == "" && took == 0 {
			break
		}
		if id != "" {
			d.end(id, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`), Codec: "json"})
		}
	}
	d.rows()
	for _, id := range d.ids {
		row, err := d.mem.Get(d.ctx, workflow.RunRef{ID: id})
		if err != nil || row.Status != journal.RunDone {
			d.t.Errorf("run %s is %s (%v) with every slot free: the runs wait for each other", id, row.Status, err)
		}
	}
}
