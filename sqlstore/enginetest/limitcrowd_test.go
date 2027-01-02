package enginetest_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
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

// TestNoPlaceIsForgottenInACrowd has more runs wait for one limit key than it has places, under
// caps from 1 to 1,000, which a person raises, lowers and lifts. The runs are of two flows that
// workers serve and of one that none does. Workers die with runs they took, several work at one
// time, and waiters are cancelled or held by an operator. A model of a few lines says who is
// let in, and each time the workers find nothing more to take, no run may wait beside a free
// place.
func TestNoPlaceIsForgottenInACrowd(t *testing.T) {
	play := func(t *testing.T, be crowdStore, clk *clock.Fake, each int) {
		told := map[string]int{}
		seed := uint64(0)
		for _, places := range []int{1, 5, 300, 1000} {
			for range each {
				seed++
				c := newCrowd(t, be, clk, seed, places, told)
				if c.play(40); t.Failed() {
					t.Fatalf("seed %d, %d places:\n%s", seed, places, strings.Join(c.log, "\n"))
				}
			}
		}
		for _, k := range slices.Sorted(maps.Keys(told)) {
			t.Logf("%7d %s", told[k], k)
		}
		for _, k := range crowdStories {
			if told[k] == 0 {
				t.Errorf("in no life: %s", k)
			}
		}
	}
	start := time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		clk := clock.NewFake(start)
		play(t, memory.New(memory.WithClock(clk)), clk, 2)
	})
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		t.Parallel()
		clk := clock.NewFake(start)
		play(t, e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend(), clk, 1)
	})
}

const (
	crowdFull     = "every place was taken, and runs waited"
	crowdMany     = "more places were free than one write offers, and more runs waited"
	crowdDied     = "a worker died with runs it was not let in with yet"
	crowdDiedMany = "a worker died with as many as one write offers"
	crowdRace     = "several workers let runs in at one time"
	crowdUnserved = "runs of a flow that nobody serves waited beside free places"
	crowdLifted   = "the cap was lifted"
	crowdPaused   = "a flow was paused"
	crowdGone     = "waiters were cancelled"
	crowdHeldBack = "~a run waits for the worker that died with all that were offered a place"
)

var crowdStories = []string{crowdFull, crowdMany, crowdDied, crowdDiedMany, crowdRace, crowdUnserved, crowdLifted, crowdPaused, crowdGone}

// crowdStore is a backend with limits and pauses.
type crowdStore interface {
	limitStore
	backend.Pauser
}

// crowdOffers is how many waiters of a flow a store has offers out for at most.
const crowdOffers = 256

// crowdRun is a run as the model knows it.
type crowdRun struct {
	id     workflow.RunID
	flow   string
	lease  *journal.Lease // nil: no worker has it, or a dead one
	isIn   bool           // it has a place
	isDead bool           // its worker died before it was let in
	isOver bool
}

// crowd is one life of a key and the runs that want it.
type crowd struct {
	t       *testing.T
	ctx     context.Context
	rnd     *rand.Rand
	be      crowdStore
	clk     *clock.Fake
	told    map[string]int
	log     []string
	places  int
	key     string
	served  []string // flows
	alone   string   // the flow that nobody serves
	paused  string
	isMixed bool // the runs that start are of all three flows
	most    backend.Limit

	mu   sync.Mutex                   // guards runs while several workers are at it
	runs map[workflow.RunID]*crowdRun // without those that ended a while ago
	made int
}

func newCrowd(t *testing.T, be crowdStore, clk *clock.Fake, seed uint64, places int, told map[string]int) *crowd {
	name := fmt.Sprintf("c%d", seed)
	return &crowd{t: t, ctx: t.Context(), rnd: rand.New(rand.NewPCG(seed, 32)), be: be, clk: clk, told: told, places: places, key: name + ":key",
		served: []string{name + "a", name + "b"}, alone: name + "z", most: backend.MaxRuns(places), runs: map[workflow.RunID]*crowdRun{}}
}

func (c *crowd) note(f string, args ...any) { c.log = append(c.log, fmt.Sprintf(f, args...)) }

func (c *crowd) play(steps int) {
	c.opens(backend.NoLimit)
	c.opens(backend.MaxRuns(1000))
	c.end(len(c.runs))
	c.opens(backend.MaxRuns(c.places))
	c.start(crowdOffers + 60)
	c.setLimit(backend.MaxRuns(1000))
	c.die(crowdOffers)
	c.quiet()
	c.isMixed = true
	for i := range steps {
		oneOf(c.rnd, i, []op{
			{12, "start", func(int) { c.start(1 + c.rnd.IntN(20)) }},
			{24, "work", func(int) { c.work(1+c.rnd.IntN(100), c.served) }},
			{20, "end", func(int) { c.end(1 + c.rnd.IntN(10)) }},
			{4, "end all", func(int) { c.end(len(c.runs)) }},
			{6, "die", func(int) { c.die(1 + c.rnd.IntN(10)) }},
			{5, "die with many", func(int) { c.die(crowdOffers) }},
			{8, "cancel", func(int) { c.cancel(1 + c.rnd.IntN(20)) }},
			{6, "pause", func(int) { c.pause() }},
			{14, "set limit", func(int) { c.setLimit(c.someLimit()) }},
			{10, "race", func(int) { c.race() }},
			{10, "quiet", func(int) { c.quiet() }},
		})
		if c.t.Failed() {
			return
		}
	}
	c.finish()
}

// opens has more runs of one flow wait for a closed key than one write offers, and opens it.
// Nobody else waits, no run ends, and no time passes: only the admissions themselves bring the
// later ones in.
func (c *crowd) opens(l backend.Limit) {
	c.end(len(c.runs))
	c.setLimit(backend.MaxRuns(0))
	c.start(max(c.places, crowdOffers) + 60)
	c.quiet()
	if c.setLimit(l); !c.t.Failed() {
		c.rest()
	}
}

func (c *crowd) someLimit() backend.Limit {
	if c.rnd.IntN(6) == 0 {
		c.told[crowdLifted]++
		return backend.NoLimit
	}
	return backend.MaxRuns([]int{0, 1, 5, c.places, c.places, 300, 1000}[c.rnd.IntN(7)])
}

func (c *crowd) setLimit(l backend.Limit) {
	c.note("the cap is %+v", l)
	if err := c.be.SetLimit(c.ctx, c.key, l); err != nil {
		c.t.Errorf("set limit: %v", err)
	}
	c.most = l
}

// start makes n runs.
func (c *crowd) start(n int) {
	c.note("%d runs start", n)
	var news []backend.NewRun
	for range n {
		c.made++
		r := &crowdRun{id: workflow.RunID(fmt.Sprintf("%s-%05d", c.key, c.made)), flow: c.served[0]}
		if c.isMixed {
			r.flow = []string{c.alone, c.served[1], c.served[1], c.served[0]}[c.rnd.IntN(4)]
		}
		c.runs[r.id] = r
		news = append(news, backend.NewRun{ID: r.id, Instance: "i" + string(r.id), Flow: r.flow, Input: []byte(`1`), InputFP: "1",
			Codec: "json", Version: 1, Priority: c.rnd.IntN(2), Limits: []journal.LimitKey{{Key: c.key, Max: 1}}})
	}
	if _, err := c.be.Create(c.ctx, news...); err != nil {
		c.t.Errorf("start: %v", err)
	}
	c.clk.Advance(time.Millisecond)
}

func (c *crowd) claim(n int, flows []string) []backend.Claimed {
	serves := map[string]backend.ServedFlow{}
	for _, f := range flows {
		serves[f] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1}}}
	}
	cs, _, err := c.be.Claim(c.ctx, backend.ClaimRequest{Node: "n" + c.key, Max: n, Lease: limitLease, LiveWithin: time.Hour, Flows: serves})
	if err != nil {
		c.t.Errorf("claim: %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, x := range cs {
		switch r := c.runs[x.Row.ID]; {
		case r == nil || r.isOver || r.lease != nil:
			c.t.Errorf("a claim took %s, which ended or is with a worker", x.Row.ID)
		default:
			r.lease, r.isDead = &x.Lease, false
		}
	}
	return cs
}

func (c *crowd) admit(x backend.Claimed) (bool, error) {
	ok, _, err := c.be.Admit(c.ctx, backend.Admission{Run: x.Row.ID, Lease: x.Lease, Keys: []journal.LimitKey{{Key: c.key, Max: 1}}})
	return ok, err
}

// work takes up to n runs and asks for a place for each: it gets one exactly when one is free.
func (c *crowd) work(n int, flows []string) int {
	cs := c.claim(n, flows)
	in, waits := 0, 0
	for _, x := range cs {
		r := c.runs[x.Row.ID]
		if r == nil || c.t.Failed() {
			return 0
		}
		has := r.isIn || !full(c.in(), c.most)
		ok, err := c.admit(x)
		if err != nil || ok != has {
			c.t.Errorf("admit %s: %v, %v; by the model %v, with %d in under %+v", r.id, ok, err, has, c.in(), c.most)
			return 0
		}
		if r.isIn = ok; ok {
			in++
			continue
		}
		waits++
		r.lease = nil
		c.told[crowdFull]++
	}
	c.note("a worker takes %d runs, and %d are let in, %d wait; %d are in", len(cs), in, waits, c.in())
	return len(cs)
}

func (c *crowd) in() (n int) {
	for _, r := range c.runs {
		if r.isIn {
			n++
		}
	}
	return n
}

// pick is up to n of the runs that f says yes to.
func (c *crowd) pick(n int, f func(r *crowdRun) bool) (out []*crowdRun) {
	for _, r := range c.runs {
		if f(r) {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b *crowdRun) int { return cmp.Compare(a.id, b.id) })
	c.rnd.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out[:min(n, len(out))]
}

func (c *crowd) end(n int) {
	rs := c.pick(n, func(r *crowdRun) bool { return r.isIn && r.lease != nil })
	c.note("%d runs end", len(rs))
	for _, r := range rs {
		if _, err := c.be.Settle(c.ctx, *r.lease, journal.Settlement{Run: r.id, Status: journal.RunDone, Output: []byte(`1`), Codec: "json"}); err != nil {
			c.t.Errorf("end %s: %v", r.id, err)
		}
		r.isIn, r.isOver, r.lease = false, true, nil
	}
}

// die has a worker take up to n runs, and nobody hears of it again. The others look for work
// meanwhile.
func (c *crowd) die(n int) {
	var cs []backend.Claimed
	for len(cs) < n {
		more := c.claim(n-len(cs), c.served)
		if cs = append(cs, more...); len(more) == 0 {
			break
		}
	}
	for _, x := range cs {
		r := c.runs[x.Row.ID]
		r.lease, r.isDead = nil, !r.isIn
	}
	if c.note("a worker dies with %d runs", len(cs)); len(cs) > 0 {
		c.told[crowdDied]++
	}
	if len(cs) >= crowdOffers {
		c.told[crowdDiedMany]++
	}
	if c.rnd.IntN(2) == 0 {
		c.rest()
	}
}

func (c *crowd) cancel(n int) {
	rs := c.pick(n, func(r *crowdRun) bool { return !r.isOver && !r.isIn && !r.isDead && r.lease == nil })
	if c.note("%d waiters are cancelled", len(rs)); len(rs) > 0 {
		c.told[crowdGone]++
	}
	for _, r := range rs {
		if _, err := c.be.Cancel(c.ctx, r.id); err != nil {
			c.t.Errorf("cancel %s: %v", r.id, err)
		}
		r.isOver = true
	}
}

// pause pauses a flow, or ends the pause.
func (c *crowd) pause() {
	flow, pauses := c.paused, c.paused == ""
	if pauses {
		flow = c.served[c.rnd.IntN(2)]
		c.paused = flow
		c.told[crowdPaused]++
	} else {
		c.paused = ""
	}
	c.note("%s is paused: %v", flow, pauses)
	if err := c.be.SetPaused(c.ctx, backend.PauseTarget{Flow: flow}, pauses); err != nil {
		c.t.Errorf("pause %s: %v", flow, err)
	}
}

// race has several workers take runs, let them in and end some of them at one time, while the
// cap changes between two numbers. Which run gets in is open. Never are more in than the larger
// one allows.
func (c *crowd) race() {
	before, was, most := c.in(), c.most, c.someLimit()
	waiters := c.pick(10, func(r *crowdRun) bool {
		return !r.isOver && !r.isIn && !r.isDead && r.lease == nil && r.flow == c.alone
	})
	var all sync.WaitGroup
	for w := range 6 {
		rnd := rand.New(rand.NewPCG(c.rnd.Uint64(), uint64(w)))
		all.Add(1)
		go func() {
			defer all.Done()
			for range 6 {
				for _, x := range c.claim(1+rnd.IntN(25), c.served) {
					ok, err := c.admit(x)
					ends := ok && rnd.IntN(3) == 0
					if err == nil && ends {
						_, err = c.be.Settle(c.ctx, x.Lease, journal.Settlement{Run: x.Row.ID, Status: journal.RunDone, Output: []byte(`1`), Codec: "json"})
					}
					if err != nil {
						c.t.Errorf("%s in a race: %v", x.Row.ID, err)
						return
					}
					c.mu.Lock()
					r := c.runs[x.Row.ID]
					if r.isIn = ok && !ends; !r.isIn {
						r.lease = nil
					}
					r.isOver = ends
					c.mu.Unlock()
				}
			}
		}()
	}
	c.setLimit(most)
	for _, r := range waiters {
		if _, err := c.be.Cancel(c.ctx, r.id); err != nil {
			c.t.Errorf("cancel %s in a race: %v", r.id, err)
		}
		r.isOver = true
	}
	all.Wait()
	c.told[crowdRace]++
	if n := c.in(); n > before && full(n-1, was) && full(n-1, most) {
		c.t.Errorf("%d are in after a race under %+v and %+v, and %d were before it", n, was, most, before)
	}
	c.note("six workers raced; %d are in", c.in())
	c.rest()
}

// rest lets the workers take what there is, until a claim finds nothing. No time passes. Then
// no run of a flow they serve waits beside a free place.
func (c *crowd) rest() {
	c.note("the workers take all there is")
	maps.DeleteFunc(c.runs, func(_ workflow.RunID, r *crowdRun) bool { return r.isOver })
	if n := c.waiting(c.served); n > crowdOffers && !full(c.in()+crowdOffers, c.most) {
		c.told[crowdMany]++
	}
	rounds := 0
	for limit := 50 + 4*len(c.runs); c.work(1+c.rnd.IntN(100), c.served) > 0; rounds++ {
		if c.t.Failed() {
			return
		}
		if rounds > limit {
			c.t.Errorf("%d claims, and there is still a run to take", rounds)
			return
		}
	}
	if _, in, err := c.be.Holders(c.ctx, c.key, 1); err != nil || in != c.in() {
		c.t.Errorf("the store says %d are in (%v), the model %d", in, err, c.in())
	}
	if full(c.in(), c.most) {
		return
	}
	if c.waiting([]string{c.alone}) > 0 {
		c.told[crowdUnserved]++
	}
	for _, f := range c.served {
		dead := 0 // each of them keeps its offer until its lease is over
		for _, r := range c.runs {
			if r.flow == f && r.isDead {
				dead++
			}
		}
		switch n := c.waiting([]string{f}); {
		case n == 0 || f == c.paused || full(c.in()+dead, c.most):
		case dead >= crowdOffers:
			c.told[crowdHeldBack]++
		default:
			c.t.Errorf("%d runs of %s wait and no worker gets one, with %d in under %+v, and %d with dead workers", n, f, c.in(), c.most, dead)
		}
	}
}

// waiting counts the runs of these flows that no worker ever had, or that wait for a place.
func (c *crowd) waiting(flows []string) (n int) {
	for _, r := range c.runs {
		if !r.isOver && !r.isIn && !r.isDead && r.lease == nil && slices.Contains(flows, r.flow) {
			n++
		}
	}
	return n
}

// quiet is rest when the leases of the dead are over.
func (c *crowd) quiet() {
	c.note("the leases of the dead end")
	c.renew()
	c.clk.Advance(limitLease / 2)
	c.renew()
	c.clk.Advance(limitLease/2 + time.Millisecond)
	c.rest()
	for _, r := range c.runs {
		if r.isDead && r.flow != c.paused {
			c.t.Errorf("nobody took %s from its dead worker", r.id)
		}
	}
}

// renew keeps the runs of the workers that live.
func (c *crowd) renew() {
	for _, r := range c.runs {
		if r.lease == nil {
			continue
		}
		if _, err := c.be.Renew(c.ctx, r.id, *r.lease, limitLease); err != nil && !errors.Is(err, context.Canceled) {
			c.t.Errorf("renew %s: %v", r.id, err)
		}
	}
}

// finish has the workers serve every flow, and each run end.
func (c *crowd) finish() {
	c.note("finish")
	if c.paused != "" {
		c.pause()
	}
	c.setLimit(backend.MaxRuns(c.places))
	c.quiet()
	c.served = append(c.served, c.alone)
	for rounds := 0; !c.t.Failed() && (c.in() > 0 || c.waiting(c.served) > 0); rounds++ {
		c.rest()
		if c.places == 1 && rounds > 5 {
			c.setLimit(backend.MaxRuns(1000))
			c.places = 1000
		}
		c.end(len(c.runs))
	}
	for _, r := range c.runs {
		if !r.isOver {
			c.t.Errorf("%s has not ended", r.id)
		}
	}
}
