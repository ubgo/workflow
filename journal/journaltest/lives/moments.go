package lives

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
)

// What somebody does at a moment of these lives, beside insideDeath and insideCancel.
const (
	momentRelease = "another release takes over"
	momentPrune   = "ended runs are pruned"
	momentStart   = "a customer orders again under the key"
	momentLetter  = "a letter comes"
	lifeHang      = "the calls of a worker hang for longer than its lease, and another one works beside it"
)

var momentActs = []string{momentRelease, momentRelease, momentPrune, momentStart, momentStart, momentLetter, insideDeath, insideCancel}

const (
	momentHeard      = "a child ended in time, less than a moment before its time was over"
	momentMissed     = "a child was done at the very moment its time was over, or after it"
	momentBehind     = "a child of an older round was at work while a later round was"
	momentLetterLate = "a letter came at the very moment that the time of its wait was over"
	momentCarried    = "a letter was kept over the end of a round"
	momentNewRound   = "a new release took a run over at its next round"
	momentMidCharge  = "another release took over while a charge was at work"
	momentAgain      = "a customer ordered again when the run before had ended"
	momentGone       = "a customer ordered again when the run before was deleted"
	momentKept       = "a customer was told of a run that was deleted"
	momentTogether   = "a prune and a start came at one moment"
	momentRepaired   = "a failed order was repaired from its child"
	momentCut        = "a try was cut off in a branch, and did its work all the same"
	momentLimit      = "the time of a whole order was over"
	momentTimed      = "a call of a child was held to its time on both sides, since no worker was replaced"
	momentDone       = "an order came to its end"
	momentUndone     = "an order that was done was given back whole"
	momentPruned     = "~undo cannot see an older round, which was pruned"
	momentRefused    = "~undo asks a person about an order that was done"
)

// MomentStories are what some life of a few thousand must have come to.
func MomentStories() []string {
	out := []string{
		momentHeard, momentMissed, momentBehind, momentLetterLate, momentCarried, momentNewRound, momentMidCharge,
		momentAgain, momentGone, momentKept, momentTogether, momentRepaired, momentCut, momentLimit, momentTimed, momentDone, momentUndone,
	}
	out = append(out, momentActs...)
	for _, p := range WorkerPoints() {
		out = append(out, "somebody acted "+string(p))
	}
	return out
}

// MomentSQLStories are what some life of a few must have come to.
func MomentSQLStories() []string {
	return []string{momentMissed, momentAgain, momentGone, momentRepaired, momentDone, momentUndone, momentRelease, momentPrune, insideDeath, lifeHang}
}

// HangStories are what some life must have come to where the calls of a worker hang.
func HangStories() []string { return []string{lifeHang} }

const (
	orderAfterPrune  = "after a prune"
	orderBesidePrune = "beside a prune"
)

// momentTime is the time that a round gives its child, in units of the life.
const momentTime = 10

// MomentHost plays the orders by workers, as an engine does, which call at around each call of their backend.
type MomentHost struct {
	Start   func(order workflow.Flow[MomentState, MomentState], keep bool) (workflow.RunID, error) // under one key
	Release func(defs ...workflow.Definition) error                                                // the worker stops, and one of this release begins
	Die     func()
	Letter  func(run workflow.RunID, s workflow.Signal[int], n int) error
	Repair  func(run workflow.RunID, from string) error
	Prune   func() error         // all that ended before now
	Hang    func() time.Duration // nil, or has the calls of the worker hang for so long, and another one works beside it
}

// MomentState is what an order knows at each round, and returns at its end.
type MomentState struct {
	Round   int           `json:"round"`
	Rounds  []momentRound `json:"rounds,omitempty"`
	Letters []int         `json:"letters,omitempty"`
	News    []int         `json:"news,omitempty"` // the rounds that the new release made
}

// momentRound is how one round went, as its order heard it.
type momentRound struct {
	Receipt string `json:"receipt"`
	Toll    string `json:"toll,omitempty"`
	Parcel  string `json:"parcel,omitempty"` // "": its time was over, and the charge was given back
}

// momentPlan is what the life draws for one round.
type momentPlan struct {
	charge, ship, wait time.Duration // how long each takes; a wait of 0: the order waits for no letter; below: its time is over
	selects            bool          // it waits with a Select
	toll               int           // 0: none; else a branch pays one, and as many tries less one are cut off
	detached           bool          // the child goes on when its time is over
	stubborn           bool          // the depot does not hear that it should stop
	fails              bool          // the first time the depot is closed
}

// momentRun is one order.
type momentRun struct {
	id          workflow.RunID
	sent        []int // the letters it was sent
	round       int   // the last one that began
	isCancelled bool
}

// momentItem is what a round charges and ships.
type momentItem struct {
	Order workflow.RunID `json:"order"`
	Round int            `json:"round"`
}

func (i momentItem) String() string { return fmt.Sprintf("round %d of %s", i.Round, i.Order) }

// momentEffect is one charge at the bank, or one parcel that left, by the key it was sent under.
type momentEffect struct {
	item  momentItem
	at    time.Time
	backs map[string]bool // by the key under which it came back
}

// momentLife is one life of a customer's orders under one key.
type momentLife struct {
	testing.TB
	st       WordStore
	unit     time.Duration // of all times; where it is a second, no moment passes by itself
	host     MomentHost
	plan     []momentPlan
	keep     bool // the key stays taken
	carries  bool // the new release takes a run over at its next round
	acts     []insideAct
	letters  []time.Duration // when they come, after the start
	byRef    bool            // a later order names no version
	limit    time.Duration   // of a whole order; 0: none
	tail     int             // an order ends when it has heard as many
	later    string          // whether the customer orders once more when all is over, and the old order deleted
	over     chan struct{}
	beside   sync.WaitGroup // the letters, and what comes at one moment with another thing
	starting sync.Mutex     // one customer orders at a time

	mu       sync.Mutex // guards all below
	times    map[InsidePoint]int
	release  int   // 1: the old one alone; 2: both; 3: the new one alone
	released []int // all of them, in their order
	runs     []*momentRun
	charges  map[string]*momentEffect
	parcels  map[string]*momentEffect
	tolls    map[string]*momentEffect
	tolled   map[momentItem]int  // how many tries
	closed   map[momentItem]bool // the depot was closed for it once
	charging int                 // how many charges are at work
	shipping map[momentItem]int
	nextID   int  // of the letters
	hasBoth  bool // from now on each release has both versions
	moved    bool // a worker died or a release changed
	log      []string
	fault    string
	how      string
	count    map[string]int
	isOver   bool      // nobody acts any more
	hangs    time.Time // until then the calls of a worker hang
}

var momentLetters = workflow.NewSignal[int]("letter")

// Moments is the life that seed names of a customer's orders under one key, which workers play. Each round of an
// order charges, and gives a child as much time as the child may need to the very second. It gives the charge back
// when that time is over, waits for a letter in the same way, and goes on as a new generation. Meanwhile releases
// change, runs are pruned, the customer orders again, and workers die. The bank and the depot know keys, and they
// alone say what is right: an order that is done heard of each child what it came to, paid once for each parcel it
// heard of and nothing for the others, and read each letter once; one key has one order at a time; and what undo
// gives back whole leaves nothing. All times are in the given unit: a second in a bubble, and less on a real clock.
func Moments(t testing.TB, st WordStore, seed int64, unit time.Duration, host func(at func(InsidePoint)) MomentHost) Life {
	r := rand.New(rand.NewSource(seed))
	m := &momentLife{
		TB: t, st: st, unit: unit, keep: r.Intn(3) == 0, carries: r.Intn(3) > 0,
		tail: r.Intn(4), later: pick(r, "", orderAfterPrune, orderBesidePrune), byRef: r.Intn(2) == 0, over: make(chan struct{}),
		times: map[InsidePoint]int{}, charges: map[string]*momentEffect{}, parcels: map[string]*momentEffect{},
		tolls: map[string]*momentEffect{}, tolled: map[momentItem]int{},
		closed: map[momentItem]bool{}, shipping: map[momentItem]int{}, count: map[string]int{},
	}
	second := func(of ...int) time.Duration { return time.Duration(pick(r, of...)) * unit }
	for range 1 + r.Intn(3) {
		m.plan = append(m.plan, momentPlan{
			charge: second(0, 0, 1, 14), ship: second(0, 9, 10, 10, 10, 11, 25), wait: second(0, 1, 10, -1), selects: r.Intn(2) == 0, toll: r.Intn(4),
			detached: r.Intn(3) == 0, stubborn: r.Intn(2) == 0, fails: r.Intn(6) == 0,
		})
	}
	for range r.Intn(4) {
		m.letters = append(m.letters, time.Duration(r.Intn(45))*unit)
	}
	for range 1 + r.Intn(4) {
		m.acts = append(m.acts, insideAct{point: pick(r, WorkerPoints()...), nth: 1 + r.Intn(12), what: pick(r, momentActs...)})
	}
	if r.Intn(3) == 0 { // two at one moment
		a := m.acts[0]
		a.what = pick(r, momentActs...)
		m.acts = append(m.acts, a)
	}
	m.acts = append(m.acts, watcherActs(r, momentActs)...)
	if r.Intn(5) == 0 {
		m.limit = second(1, 9, 10, 11, 14, 20, 24, 25, 34)
	}
	m.say("seed %d: the key is kept: %v; rounds %+v; the new release takes over: %v; "+
		"letters %v, and the end after %d; acts %+v; the customer orders once more: %q; an order has %v",
		seed, m.keep, m.plan, m.carries, m.letters, m.tail, m.acts, m.later, m.limit)
	if m.host = host(m.at); m.host.Hang != nil {
		m.acts[0].what = lifeHang
		m.say("and %s, at %s", lifeHang, m.acts[0].point)
	}
	m.play()
	m.stop()
	m.mu.Lock() // somebody may still be in the middle of an act
	defer m.mu.Unlock()
	life := Life{Log: slices.Clone(m.log), Count: maps.Clone(m.count)}
	if m.fault != "" {
		life.Count[m.fault]++
		life.Faults = map[string]string{m.fault: m.how + "\n" + strings.Join(m.log, "\n")}
	}
	return life
}

// say and lie are used with m.mu held, or before anything runs.
func (m *momentLife) say(format string, a ...any) { m.log = append(m.log, fmt.Sprintf(format, a...)) }

func (m *momentLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

func (m *momentLife) locked(do func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	do()
}

// definitions are the flows of a release.
func (m *momentLife) definitions(release int) []workflow.Definition {
	kid := m.kid()
	switch release {
	case 1:
		return []workflow.Definition{m.order(1), kid}
	case 2:
		return []workflow.Definition{m.order(1), m.order(2), kid}
	}
	return []workflow.Definition{m.order(2, workflow.UpgradeFrom(1)), kid}
}

// order is the flow of the orders in one version. The new one makes one more call in each round.
func (m *momentLife) order(version int, opts ...workflow.DefineOption) workflow.Flow[MomentState, MomentState] {
	opts = append(opts, workflow.Version(version), workflow.Accepts(momentLetters))
	if version == 2 && m.carries {
		opts = append(opts, workflow.ContinueFrom(1))
	}
	if m.limit > 0 {
		opts = append(opts, workflow.Timeout(m.limit))
	}
	kid := m.kid()
	fl := workflow.Define("moment-order", func(ctx workflow.Ctx, s MomentState) (MomentState, error) {
		if workflow.Info(ctx).Version == 2 {
			if _, err := workflow.Run(ctx, "news", func(context.Context) (bool, error) { return true, nil }); err != nil {
				return s, err
			}
			s.News = append(s.News, s.Round)
		}
		plan, item := m.plan[s.Round], momentItem{workflow.Info(ctx).Ref.ID, s.Round}
		m.roundBegins(item, len(s.Letters))
		receipt, err := workflow.Do(ctx, "charge", momentBank{m}, item)
		if err != nil {
			return s, err
		}
		charge, _ := workflow.LastCall(ctx)
		toll := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return m.paysToll(ctx, item) })
		look := workflow.Go(ctx, func(ctx workflow.Ctx) (bool, error) {
			return workflow.Run(ctx, "look", func(context.Context) (bool, error) { return true, nil })
		})
		round := momentRound{Receipt: receipt}
		limits := []workflow.ChildOption{workflow.Timeout(momentTime * m.unit)}
		if plan.detached {
			limits = append(limits, workflow.Detach())
		}
		round.Parcel, err = workflow.Call(ctx, "ship", kid, item, limits...)
		switch {
		case errors.Is(err, workflow.ErrTimeout):
			if _, err := workflow.Do(workflow.Compensating(ctx, charge), "refund", momentRefund{m}, receipt); err != nil {
				return s, err
			}
		case err != nil:
			return s, err
		}
		if round.Toll, err = toll.Get(ctx); err != nil {
			return s, err
		}
		if _, err := look.Get(ctx); err != nil {
			return s, err
		}
		s.Rounds = append(s.Rounds, round)
		if plan.wait != 0 {
			n, err := plan.letter(ctx)
			switch {
			case err == nil:
				s.Letters = append(s.Letters, n)
			case !errors.Is(err, workflow.ErrTimeout):
				return s, err
			}
		}
		if s.Round+1 < len(m.plan) {
			s.Round++
			return s, workflow.Ref[MomentState, MomentState]("moment-order").ContinueAsNew(ctx, s)
		}
		for len(s.Letters) < m.tail {
			n, err := workflow.Wait(ctx, "rest", momentLetters)
			if err != nil {
				return s, err
			}
			s.Letters = append(s.Letters, n)
		}
		return s, nil
	}, opts...)
	return fl.LimitBy(1, func(MomentState) string { return "till" }, workflow.ReleaseWhileWaiting())
}

// kid ships the parcel of a round.
func (m *momentLife) kid() workflow.Flow[momentItem, string] {
	return workflow.Define("moment-kid", func(ctx workflow.Ctx, item momentItem) (string, error) {
		return workflow.Do(ctx, "ship", momentDepot{m}, item, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	}).LimitBy(2, func(momentItem) string { return "van" }, workflow.ReleaseWhileWaiting())
}

// paysToll pays the toll of a round in a branch. The first tries work for longer than they may, and do not hear that.
func (m *momentLife) paysToll(ctx workflow.Ctx, item momentItem) (string, error) {
	if m.plan[item.Round].toll == 0 {
		return "", nil
	}
	return workflow.Do(ctx, "toll", momentToll{m}, item, workflow.Timeout(m.unit),
		workflow.Retry(workflow.RetryPolicy{Attempts: 20, Initial: m.unit, Max: m.unit}))
}

// letter waits for a letter as long as the plan says.
func (p momentPlan) letter(ctx workflow.Ctx) (int, error) {
	if !p.selects {
		return workflow.Wait(ctx, "letter", momentLetters, workflow.Timeout(p.wait))
	}
	return workflow.Select(ctx, "letter",
		workflow.On(momentLetters, func(_ workflow.Ctx, n int) (int, error) { return n, nil }),
		workflow.OnTimeout(p.wait, func(workflow.Ctx) (int, error) { return 0, workflow.ErrTimeout }))
}

// roundBegins notes a story.
func (m *momentLife) roundBegins(item momentItem, heard int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if o := m.runOf(item.Order); o != nil && item.Round > o.round {
		if o.round = item.Round; len(o.sent) > heard {
			m.count[momentCarried]++
		}
	}
}

func (m *momentLife) runOf(id workflow.RunID) *momentRun {
	for _, o := range m.runs {
		if o.id == id {
			return o
		}
	}
	return nil
}

var errLifeOver = errors.New("the life is over")

// works takes its time, and ends early only when it listens and is told to stop, or the life is over.
func (m *momentLife) works(ctx context.Context, d time.Duration, listens bool) error {
	if d == 0 {
		return nil
	}
	over := time.NewTimer(d)
	defer over.Stop()
	var stop <-chan struct{}
	if listens {
		stop = ctx.Done()
	}
	select {
	case <-over.C:
		return nil
	case <-stop:
		return context.Cause(ctx)
	case <-m.over:
		return errLifeOver
	}
}

// makes notes an effect, once for each key. m.mu is held.
func (m *momentLife) makes(what string, all map[string]*momentEffect, item momentItem, key string) {
	if all[key] != nil {
		return
	}
	for other, e := range all {
		if e.item == item {
			m.lie(what+" is made twice", "%v: %s and %s", item, other, key)
		}
	}
	all[key] = &momentEffect{item: item, at: time.Now(), backs: map[string]bool{}}
	m.say("  %s, %v: %s", what, item, key)
}

// comesBack notes that an effect is taken back. m.mu is held.
func (m *momentLife) comesBack(what string, all map[string]*momentEffect, name, key string) {
	e := all[name]
	if e == nil {
		m.lie(what+" comes back, and nobody made it", "%s", name)
		return
	}
	m.say("  %s comes back, %v: %s", what, e.item, key)
	if e.backs[key] = true; len(e.backs) > 1 {
		m.lie(what+" comes back twice", "%v: %v", e.item, e.backs)
	}
}

const (
	aCharge = "a charge"
	aParcel = "a parcel"
	aToll   = "a toll"
)

// momentBank charges for a round, and gives that back.
type momentBank struct{ m *momentLife }

func (momentBank) Name() string  { return "charge" }
func (momentBank) Keyed() bool   { return true }
func (momentBank) CanUndo() bool { return true }

func (b momentBank) Run(ctx context.Context, item momentItem) (string, error) {
	m, key := b.m, callKey(ctx)
	m.locked(func() {
		m.charging++
		for other, n := range m.shipping {
			if n > 0 && other.Order == item.Order && other.Round < item.Round {
				m.count[momentBehind]++
			}
		}
	})
	defer m.locked(func() { m.charging-- })
	m.at(AtCharge)
	if err := m.works(ctx, m.plan[item.Round].charge, true); err != nil {
		return "", err
	}
	m.locked(func() { m.makes(aCharge, m.charges, item, key) })
	return key, nil
}

func (b momentBank) Undo(ctx context.Context, _ momentItem, receipt string) error {
	b.m.locked(func() { b.m.comesBack(aCharge, b.m.charges, receipt, "undo "+callKey(ctx)) })
	return nil
}

// momentToll pays a toll.
type momentToll struct{ m *momentLife }

func (momentToll) Name() string  { return "toll" }
func (momentToll) Keyed() bool   { return true }
func (momentToll) CanUndo() bool { return true }

func (b momentToll) Run(ctx context.Context, item momentItem) (string, error) {
	m, key := b.m, callKey(ctx)
	var takes time.Duration
	m.locked(func() {
		if m.tolled[item]++; m.tolled[item] < m.plan[item.Round].toll {
			takes = 3 * m.unit
			m.count[momentCut]++
		}
		m.charging++
	})
	defer m.locked(func() { m.charging-- })
	if err := m.works(ctx, takes, false); err != nil {
		return "", err
	}
	m.locked(func() { m.makes(aToll, m.tolls, item, key) })
	return key, nil
}

func (b momentToll) Undo(ctx context.Context, _ momentItem, receipt string) error {
	b.m.locked(func() { b.m.comesBack(aToll, b.m.tolls, receipt, callKey(ctx)) })
	return nil
}

// momentRefund gives a charge back by its receipt.
type momentRefund struct{ m *momentLife }

func (momentRefund) Name() string { return "refund" }
func (momentRefund) Keyed() bool  { return true }

func (b momentRefund) Run(ctx context.Context, receipt string) (string, error) {
	b.m.locked(func() { b.m.comesBack(aCharge, b.m.charges, receipt, callKey(ctx)) })
	return "back", nil
}

// momentDepot ships a parcel, and fetches it back.
type momentDepot struct{ m *momentLife }

func (momentDepot) Name() string  { return "ship" }
func (momentDepot) Keyed() bool   { return true }
func (momentDepot) CanUndo() bool { return true }

func (d momentDepot) Run(ctx context.Context, item momentItem) (string, error) {
	m, key := d.m, callKey(ctx)
	plan, isClosed := m.plan[item.Round], false
	m.locked(func() {
		isClosed = plan.fails && !m.closed[item]
		m.closed[item] = true
		m.shipping[item]++
		m.say("  the depot begins, %v: %s; it is closed: %v", item, key, isClosed)
	})
	defer m.locked(func() { m.shipping[item]-- })
	if isClosed {
		return "", workflow.Permanent(errDepotClosed)
	}
	if err := m.works(ctx, plan.ship, !plan.stubborn); err != nil {
		return "", err
	}
	m.locked(func() { m.makes(aParcel, m.parcels, item, key) })
	return key, nil
}

var errDepotClosed = errors.New("the depot is closed")

func (d momentDepot) Undo(ctx context.Context, _ momentItem, parcel string) error {
	d.m.locked(func() { d.m.comesBack(aParcel, d.m.parcels, parcel, callKey(ctx)) })
	return nil
}
