package lives

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// The calls of an order of these lives, in the order its body makes them.
var repairCalls = []string{"charge#0", "ship#0", "ok#0", "job#0", "quote#0", "mail#0"}

const (
	repairReset  = "an operator resets the order"
	repairAnswer = "somebody says yes"
	repairSlow   = "a call of the store takes long"
	repairEmpty  = "somebody sends a yes with nothing in it, and it is refused"
)

var repairActs = []string{repairReset, repairReset, repairReset, repairAnswer, repairEmpty, repairSlow, insideDeath}

const (
	repairOfFailed  = "a failed order was reset"
	repairOfWaiting = "an order that waits was reset"
	repairOfDone    = "an order that was done was reset"
	repairNewKey    = "a call got a new key, and worked once more"
	repairOtherKey  = "a call with a new key was held to it"
	repairSameKey   = "a call that had worked was made again under its key"
	repairDropped   = "a yes was dropped, and a later one counted"
	repairHeardYes  = "a yes counted again after a reset"
	repairSeen      = "a reset was made as its plan was seen"
	repairLost      = "the answer to a start was lost, and the run was there"
	repairNoStart   = "a start failed, and no run was there"
	repairTwice     = "an action asked for its run twice in one try"
	repairUndone    = "an order that was repaired was given back whole"
	repairRefused   = "~undo asks a person about an order that was repaired"
	repairAsked     = "an order stops and asks about a parcel that was sent after the yes to a new one"
	repairBusy      = "~a reset is refused, since somebody has the order"
)

// RepairStories are what some life of a few thousand must have come to.
func RepairStories() []string {
	return append([]string{
		repairOfFailed, repairOfWaiting, repairOfDone, repairNewKey, repairOtherKey, repairSameKey, repairDropped, repairHeardYes, repairSeen,
		repairLost, repairNoStart, repairTwice, repairUndone, repairAsked,
	}, repairActs...)
}

// RepairSQLStories are what some life of a few must have come to.
func RepairSQLStories() []string {
	return []string{repairOfFailed, repairNewKey, repairSameKey, repairLost, repairNoStart, repairUndone, repairReset, insideDeath, lifeHang}
}

// RepairHost plays the order by workers, as an engine does, which call at around each call of their backend.
type RepairHost struct {
	Start   func(order workflow.Flow[int, RepairEnd]) (workflow.RunID, error)
	Release func(defs ...workflow.Definition) error
	Die     func()
	Lease   time.Duration        // of a worker
	Hang    func() time.Duration // nil, or has the calls of the worker hang for so long, and another one works beside it
	Say     func(run workflow.RunID, s workflow.Signal[RepairYes], n int) error
	Empty   func(run workflow.RunID, s workflow.Signal[RepairYes]) error // sends null to a run whose flow the sender has
	Plan    func(run workflow.RunID, req journal.ResetRequest) (journal.ResetPlan, error)
	Reset   func(run workflow.RunID, req journal.ResetRequest) error
	// Job starts a job from an action, over a store that does with the write what reply says.
	Job func(ctx context.Context, job workflow.Flow[int, int], reply StartReply) (workflow.RunID, error)
}

// StartReply is what becomes of a start.
type StartReply int

const (
	StartAnswered StartReply = iota // it is made, and the answer comes
	StartLost                       // it is made, and the answer is lost
	StartFailed                     // it is not made
)

// RepairEnd is what an order returns.
type RepairEnd struct {
	Charge string         `json:"charge"`
	Parcel string         `json:"parcel"`
	Yes    int            `json:"yes"`
	Job    workflow.RunID `json:"job"`
	Mail   string         `json:"mail"`
}

// repairEffect is what one key did at a provider.
type repairEffect struct {
	call  string
	backs map[string]bool
}

// repairLife is one life of an order that operators reset, while its workers die and its store is slow.
type repairLife struct {
	testing.TB
	st      WordStore
	unit    time.Duration
	host    RepairHost
	id      workflow.RunID
	takes   map[string]time.Duration // how long a call works
	noes    map[string]int           // so many times its provider says a definite no first
	replies []StartReply             // of the starts of the job, one after another; then they are answered
	trips   int                      // so many tries of the job fail after their start
	since   bool                     // only a yes that comes after its wait counts
	acts    []insideAct
	seeds   []int64 // what each reset does
	over    chan struct{}
	resets  sync.Mutex // one operator at a time; guards asked
	asked   int        // how many resets operators tried

	mu      sync.Mutex // guards all below
	times   map[InsidePoint]int
	effects map[string]*repairEffect // by key
	allowed map[string]int           // by call: how many new keys operators gave it
	sent    int                      // so many times a parcel was asked for at the provider
	quotes  int                      // so many prices were asked for
	isCut   bool                     // a worker died or its calls hung, so nobody may know whether its run did anything
	early   bool                     // an operator gave the parcel a new key while a child could still act
	working int
	answers int                          // the yeses said so far
	done    map[int]journal.ResetRequest // the resets, by the attempt that each began
	isOver  bool
	hangs   time.Time // until then the calls of a worker hang
	log     []string
	fault   string
	how     string
	count   map[string]int
}

// RepairYes is a yes, with its number. One without a number must never count.
type RepairYes struct {
	N int `json:"n" workflow:"required"`
}

var repairYes = workflow.NewSignal[RepairYes]("yes")

// Repairs is the life that seed names of an order that charges, lets a child ship, waits for a yes, starts a job
// from an action and sends a mail with a price that is another one each time. Each of them may be refused first, and
// the start of the job may fail or lose its answer, so that the action asks again in the same try or in the next.
// Operators reset the order from any call, whether it failed, waits or is done, with new keys or dropped signals or
// neither. The providers know keys, and the life counts for itself: no call works under more keys than operators
// gave it, one key starts one job, a yes that was dropped never counts again and one that was not does, and what
// undo gives back whole leaves nothing.
func Repairs(t testing.TB, st WordStore, seed int64, unit time.Duration, host func(at func(InsidePoint)) RepairHost) Life {
	r := rand.New(rand.NewSource(seed))
	m := &repairLife{
		TB: t, st: st, unit: unit, since: r.Intn(2) == 0, trips: r.Intn(3), over: make(chan struct{}),
		takes: map[string]time.Duration{}, noes: map[string]int{}, times: map[InsidePoint]int{},
		effects: map[string]*repairEffect{}, allowed: map[string]int{}, done: map[int]journal.ResetRequest{}, count: map[string]int{},
	}
	for _, call := range []string{"charge", "ship", "mail"} {
		m.takes[call] = time.Duration(pick(r, 0, 0, 1, 7, 14)) * unit
		if r.Intn(4) == 0 {
			m.noes[call] = 1
		}
	}
	for range r.Intn(5) {
		m.replies = append(m.replies, pick(r, StartAnswered, StartLost, StartFailed))
	}
	for range 1 + r.Intn(4) {
		a := insideAct{point: pick(r, WorkerPoints()...), nth: 1 + r.Intn(12), what: pick(r, repairActs...)}
		// a pass saves under its lock, and no time passes in a bubble while another goroutine waits for that
		if isBubble := unit >= time.Second; isBubble && a.what == repairSlow && (a.point == BeforePut || a.point == AfterPut) {
			a.point = AfterRead
		}
		m.acts = append(m.acts, a)
	}
	for range 5 {
		m.seeds = append(m.seeds, r.Int63())
	}
	m.acts = append(m.acts, watcherActs(r, repairActs)...)
	m.say("seed %d: works for %v; refused first %v; the starts %v, and %d tries fail after one; only a later yes: %v; acts %+v",
		seed, m.takes, m.noes, m.replies, m.trips, m.since, m.acts)
	if m.host = host(m.at); m.host.Hang != nil {
		m.acts[0].what = lifeHang
		if r.Intn(2) == 0 { // at the save of some call of the order
			m.acts[0].point, m.acts[0].nth = BeforePut, 2+r.Intn(8)
		}
		m.say("and %s, at %s, number %d", lifeHang, m.acts[0].point, m.acts[0].nth)
	}
	m.play()
	m.locked(func() { m.isOver = true })
	close(m.over)
	m.mu.Lock()
	defer m.mu.Unlock()
	life := Life{Log: slices.Clone(m.log), Count: maps.Clone(m.count)}
	if m.fault != "" {
		life.Count[m.fault]++
		life.Faults = map[string]string{m.fault: m.how + "\n" + strings.Join(m.log, "\n")}
	}
	return life
}

// say and lie are used with m.mu held, or before anything runs.
func (m *repairLife) say(format string, a ...any) { m.log = append(m.log, fmt.Sprintf(format, a...)) }

func (m *repairLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

func (m *repairLife) locked(do func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	do()
}

func (m *repairLife) flow() workflow.Flow[int, RepairEnd] {
	once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
	kid := m.kid()
	return workflow.Define("repair-order", func(ctx workflow.Ctx, _ int) (end RepairEnd, err error) {
		if end.Charge, err = workflow.Do(ctx, "charge", repairAct{m, "charge"}, 0, once); err != nil {
			return end, err
		}
		if end.Parcel, err = workflow.Call(ctx, "ship", kid, 0); err != nil {
			return end, err
		}
		if err := workflow.Progress(ctx, "it waits for a yes"); err != nil {
			return end, err
		}
		if err := workflow.Event(ctx, "left", "the parcel has left", workflow.Attrs(slog.String("parcel", end.Parcel))); err != nil {
			return end, err
		}
		var opts []workflow.WaitOption
		if m.since {
			opts = append(opts, workflow.SinceReached())
		}
		yes, err := workflow.Wait(ctx, "ok", repairYes, opts...)
		if end.Yes = yes.N; err != nil {
			return end, err
		}
		if end.Job, err = workflow.Do(ctx, "job", repairStart{m}, 0, workflow.Retry(workflow.RetryPolicy{Attempts: 20, Initial: m.unit})); err != nil {
			return end, err
		}
		// Each look at the price has another answer. So when a worker whose lease is over could save its own, and go on
		// with that, a second mail would leave, or the mail that left would be of another price than the one in the history.
		price, err := workflow.Run(ctx, "quote", func(context.Context) (n int, err error) {
			m.locked(func() { m.quotes++; n = m.quotes })
			return n, nil
		})
		if err != nil {
			return end, err
		}
		if end.Mail, err = workflow.Do(ctx, "mail", repairAct{m, "mail"}, price, once); err != nil || m.host.Hang == nil {
			return end, err
		}
		// Calls that hung come through by now. What they changed in the history is read after the night.
		return end, workflow.Sleep(ctx, "night", m.host.Lease*3/2)
	}, workflow.Accepts(repairYes))
}

func (m *repairLife) kid() workflow.Flow[int, string] {
	return workflow.Define("repair-kid", func(ctx workflow.Ctx, _ int) (string, error) {
		return workflow.Do(ctx, "ship", repairAct{m, "ship"}, 0, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	})
}

func (m *repairLife) job() workflow.Flow[int, int] {
	return workflow.Define("repair-job", func(ctx workflow.Ctx, _ int) (int, error) {
		id := string(workflow.Info(ctx).Ref.ID)
		m.locked(func() {
			if m.effects[id] == nil {
				m.does("job", id)
			}
		})
		return 0, nil
	})
}

// works takes its time, and hears when it should stop.
func (m *repairLife) works(ctx context.Context, d time.Duration) error {
	if d == 0 {
		return nil
	}
	m.locked(func() { m.working++ })
	defer m.locked(func() { m.working-- })
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-m.over:
		return errLifeOver
	}
}

// repairAct is a charge, a parcel or a mail, at a provider that knows keys.
type repairAct struct {
	m    *repairLife
	call string
}

func (a repairAct) Name() string { return a.call }
func (repairAct) Keyed() bool    { return true }
func (repairAct) CanUndo() bool  { return true }
func (a repairAct) Undo(ctx context.Context, _ int, out string) error {
	a.m.locked(func() { a.m.comesBack(a.call, out, callKey(ctx)) })
	return nil
}

func (a repairAct) Run(ctx context.Context, _ int) (string, error) {
	m, key := a.m, callKey(ctx)
	switch a.call {
	case "charge":
		m.at(AtCharge)
	case "ship":
		m.locked(func() { m.sent++ })
	}
	if err := m.works(ctx, m.takes[a.call]); err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if e := m.effects[key]; e != nil {
		m.count[repairSameKey]++
		return key, nil
	}
	if m.noes[a.call] > 0 {
		m.noes[a.call]--
		m.say("  the provider refuses: %s, %s", a.call, key)
		return "", workflow.Permanent(errRepairNo)
	}
	m.does(a.call, key)
	return key, nil
}

var errRepairNo = errors.New("not today")

// does notes what one key did, and holds the number of keys. m.mu is held.
func (m *repairLife) does(call, key string) {
	m.say("  %s works: %s", call, key)
	m.effects[key] = &repairEffect{call: call, backs: map[string]bool{}}
	n := 0
	for _, e := range m.effects {
		if e.call == call {
			n++
		}
	}
	if n > 1+m.allowed[call] {
		m.lie("a call works once more, and nobody asked for it", "%s under %d keys, and operators gave it %d", call, n, m.allowed[call])
	}
	if n > 1 {
		m.count[repairNewKey]++
	}
}

func (m *repairLife) comesBack(call, name, key string) {
	e := m.effects[name]
	if e == nil || e.call != call {
		m.lie("something comes back that was never done", "%s: %s", call, name)
		return
	}
	m.say("  %s comes back: %s", call, name)
	if e.backs[key] = true; len(e.backs) > 1 {
		m.lie("one thing comes back twice", "%s: %v", name, e.backs)
	}
}

// repairStart starts a job from an action, as a flow does that lets other work go on alone.
type repairStart struct{ m *repairLife }

func (repairStart) Name() string  { return "job" }
func (repairStart) Keyed() bool   { return true }
func (repairStart) CanUndo() bool { return true }

func (a repairStart) Undo(ctx context.Context, _ int, job workflow.RunID) error {
	a.m.locked(func() { a.m.comesBack("job", string(job), callKey(ctx)) })
	return nil
}

func (a repairStart) Run(ctx context.Context, _ int) (workflow.RunID, error) {
	m := a.m
	var id workflow.RunID
	var err error
	for try := range 2 { // it asks once more when the first answer is an error
		reply, trips := StartAnswered, false
		m.locked(func() {
			if len(m.replies) > 0 {
				reply, m.replies = m.replies[0], m.replies[1:]
			}
			if try > 0 {
				m.count[repairTwice]++
			}
		})
		id, err = m.host.Job(ctx, m.job(), reply)
		m.locked(func() {
			m.say("  a job is asked for, %d: %s, %v", reply, id, err)
			switch {
			case reply == StartLost && err != nil:
				m.count[repairLost]++
			case reply == StartFailed && err != nil:
				m.count[repairNoStart]++
			}
			if errors.Is(err, workflow.ErrExists) {
				err = nil
			}
			if trips = err == nil && m.trips > 0; trips {
				m.trips--
			}
		})
		if trips {
			return "", errors.New("the network fails after the start")
		}
		if err == nil {
			return id, nil
		}
	}
	return "", err
}

// at is called at each moment of a worker.
func (m *repairLife) at(p InsidePoint) {
	var acts []insideAct
	m.locked(func() {
		if m.isOver {
			return
		}
		m.times[p]++
		for _, a := range m.acts {
			if a.point == p && a.nth == m.times[p] {
				acts = append(acts, a)
			}
		}
	})
	if panics, isLost := trips(p, acts); panics {
		m.locked(func() {
			m.isCut = m.isCut || isLost
			m.count[lifeTrips+", "+string(p)]++
		})
		defer panic(errTrips) // when the others have acted
	}
	for _, a := range acts {
		did := true
		switch a.what {
		case insideDeath:
			m.locked(func() { m.isCut = true })
			m.host.Die()
		case lifeHang:
			m.locked(func() { m.isCut = true })
			long := m.host.Hang()
			m.locked(func() { m.hangs = time.Now().Add(long) })
		case repairReset:
			did = m.reset()
		case repairAnswer:
			did = m.answer()
		case repairEmpty:
			did = m.empty()
		case repairSlow:
			_ = m.works(bg, time.Duration(3+4*a.nth%24)*m.unit)
		}
		m.locked(func() {
			if m.say("%s (number %d): %s: %v", a.point, a.nth, a.what, did); did {
				m.count[a.what]++
			}
		})
	}
}

func (m *repairLife) answer() bool {
	m.resets.Lock()
	defer m.resets.Unlock()
	n := 0
	m.locked(func() { m.answers++; n = m.answers })
	err := m.host.Say(m.id, repairYes, n)
	if err != nil && !errors.Is(err, workflow.ErrRunEnded) && !errors.Is(err, journal.ErrNotFound) {
		m.locked(func() { m.lie("an act fails", "a yes: %v", err) })
	}
	return err == nil
}

// empty is an operator who forgets the number.
func (m *repairLife) empty() bool {
	err := m.host.Empty(m.id, repairYes)
	m.locked(func() {
		if !errors.Is(err, workflow.ErrDecode) && !errors.Is(err, workflow.ErrRunEnded) {
			m.lie("a yes with nothing in it is not refused", "%v", err)
		}
	})
	return errors.Is(err, workflow.ErrDecode)
}

// reset has an operator reset the order from one of its calls.
func (m *repairLife) reset() bool {
	m.resets.Lock()
	defer m.resets.Unlock()
	if m.asked >= len(m.seeds) {
		return false
	}
	v, err := m.st.View(bg, m.id)
	if err != nil {
		return false
	}
	r := rand.New(rand.NewSource(m.seeds[m.asked]))
	var there []string
	for _, c := range repairCalls {
		if slices.ContainsFunc(v.Records, func(rec journal.Record) bool { return rec.Key == c }) {
			there = append(there, c)
		}
	}
	if len(there) == 0 {
		return false
	}
	m.asked++
	from := r.Intn(len(there))
	req := journal.ResetRequest{From: there[from], DropSignals: r.Intn(3) == 0, KeepDone: r.Intn(3) == 0}
	for _, c := range there[from:] {
		if c != "ok#0" && c != "quote#0" && r.Intn(3) == 0 {
			req.NextKey = append(req.NextKey, c)
		}
	}
	isSeen := r.Intn(2) == 0
	if isSeen {
		plan, err := m.host.Plan(m.id, req)
		if err != nil {
			return m.refused(v, req, err)
		}
		req.Seen = plan.Mark
	}
	back := m.willReset(req)
	if err := m.resetNow(v, req); err != nil {
		m.locked(back)
		return m.refused(v, req, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.done[v.Attempt+1] = req
	m.say("the order, which was %s, is reset: %+v", v.Status, req)
	switch v.Status {
	case journal.RunFailed:
		m.count[repairOfFailed]++
	case journal.RunWaiting:
		m.count[repairOfWaiting]++
	case journal.RunDone:
		m.count[repairOfDone]++
	}
	if isSeen {
		m.count[repairSeen]++
	}
	return true
}

// resetNow resets the order, which was as v shows, and notes whether a child could still act as it got a new key.
func (m *repairLife) resetNow(v journal.View, req journal.ResetRequest) error {
	isNew := slices.Contains(req.NextKey, "ship#0")
	if isNew && !m.areStopped(v) {
		m.locked(func() { m.early = true })
	}
	err := m.host.Reset(m.id, req)
	if err != nil || !isNew {
		return err
	}
	now, err := m.st.View(bg, m.id)
	if err == nil && !m.areStopped(now) { // it began after v was read
		m.locked(func() { m.early = true })
	}
	return err
}

// willReset gives the calls their new keys, before the next attempt may use them. It returns what takes that back.
func (m *repairLife) willReset(req journal.ResetRequest) (back func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	allowed := maps.Clone(m.allowed)
	for _, c := range req.NextKey {
		m.allowed[strings.TrimSuffix(c, "#0")]++
	}
	if at := slices.Index(repairCalls, req.From); at <= slices.Index(repairCalls, "quote#0") && !slices.Contains(req.NextKey, "mail#0") {
		m.allowed["mail"]++ // it asks for the price again, and another price is another mail
	}
	return func() { m.allowed = allowed }
}

// holdYes holds the yes of each attempt to what the resets said: one that was dropped never counts again, and one
// that a reset kept counts in the next attempt that waits. m.mu is held.
func (m *repairLife) holdYes(v journal.View, last int) {
	const wait = "ok#0"
	expects, dropped := 0, []int(nil)
	holds := func(attempt, n int) {
		switch {
		case slices.Contains(dropped, n):
			m.lie("a yes that was dropped counts again", "%d in attempt %d, dropped %v", n, attempt, dropped)
		case expects != 0 && n != expects:
			m.lie("a reset that keeps the signals lost a yes", "%d counts in attempt %d, and %d counted before", n, attempt, expects)
		case expects != 0:
			m.count[repairHeardYes]++
		case len(dropped) > 0:
			m.count[repairDropped]++
		}
	}
	for attempt := 1; attempt < v.Attempt; attempt++ {
		var took RepairYes
		for _, p := range v.Past {
			for _, rec := range p.Records {
				if p.Attempt == attempt && rec.Key == wait && rec.Kind == journal.KindWait && rec.Status == journal.StatusDone {
					if err := json.Unmarshal(rec.Output, &took); err != nil {
						m.Error(err)
					}
				}
			}
		}
		req := m.done[attempt+1]
		if slices.Index(repairCalls, req.From) > slices.Index(repairCalls, wait) {
			continue // the wait stands
		}
		if took.N != 0 {
			holds(attempt, took.N)
		}
		switch {
		case req.DropSignals && took.N != 0:
			expects, dropped = 0, append(dropped, took.N)
		case req.DropSignals && m.since:
			expects = 0 // the new wait passes over what is there
		case took.N != 0:
			expects = took.N
		}
	}
	holds(v.Attempt, last)
}

// holdLine holds the history to one line for the parcel that the order has. m.mu is held.
func (m *repairLife) holdLine(v journal.View, parcel string) {
	var lines []string
	for _, r := range v.Records {
		if r.Kind == journal.KindEvent {
			lines = append(lines, string(r.Output))
		}
	}
	if len(lines) != 1 || !strings.Contains(lines[0], parcel) {
		m.lie("the line of an event is not there once", "for parcel %s: %q", parcel, lines)
	}
}

// holdKeys holds each call to the keys that operators gave it: after a reset that names it in NextKey it never
// works under a key that it had before. m.mu is held.
func (m *repairLife) holdKeys(v journal.View) {
	type sent struct {
		attempt int
		key     string
	}
	keys := map[string][]sent{}
	note := func(attempt int, r journal.Record) { // each call returns what its provider knows it by
		if r.Kind != journal.KindSignal && r.Status == journal.StatusDone {
			keys[r.Key] = append(keys[r.Key], sent{attempt, string(r.Output)})
		}
	}
	for _, p := range v.Past {
		for _, r := range p.Records {
			note(p.Attempt, r)
		}
	}
	for _, r := range v.Records {
		note(v.Attempt, r)
	}
	for attempt, req := range m.done {
		for _, call := range req.NextKey {
			for _, old := range keys[call] {
				for _, later := range keys[call] {
					switch {
					case old.attempt >= attempt || later.attempt < attempt:
					case old.key == later.key:
						m.lie("a call that got a new key works under its old one", "%s in attempts %d and %d, and the reset to attempt %d gave it another: %s",
							call, old.attempt, later.attempt, attempt, old.key)
					default:
						m.count[repairOtherKey]++
					}
				}
			}
		}
	}
}

// refused holds a reset that was refused to the reasons there are: somebody has the order, or it changed meanwhile.
func (m *repairLife) refused(was journal.View, req journal.ResetRequest, err error) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.say("a reset is refused, %+v: %v", req, err)
	if errors.Is(err, journal.ErrMisuse) && m.mayAsk() && !slices.Contains(req.NextKey, "ship#0") {
		m.count[repairAsked]++
		return false
	}
	isStill := was.Status.Stopped() && m.working == 0
	if (errors.Is(err, journal.ErrLeaseLost) || errors.Is(err, journal.ErrPlanChanged)) && !isStill {
		m.count[repairBusy]++
		return false
	}
	m.lie("a reset is refused, and nothing stands against it", "the order was %s: %+v: %v", was.Status, req, err)
	return false
}

// mayAsk reports whether the order may ask about a parcel: an operator gave the call a new key while its child could
// still act, and it did, or its worker was lost and nobody knows. That yes was to what stood then, so a person is asked again. m.mu is held.
func (m *repairLife) mayAsk() bool { return m.early && (m.sent > 0 || m.isCut) }

// play plays the order until it is done and nobody resets it any more.
func (m *repairLife) play() {
	id, err := m.host.Start(m.flow())
	if err != nil {
		m.Fatal(err)
	}
	m.id = id
	if err := m.host.Release(m.flow(), m.kid(), m.job()); err != nil {
		m.Fatal(err)
	}
	quiet := 0
	for tick := 0; quiet < 3; tick++ {
		<-time.After(5 * m.unit)
		v, err := m.st.View(bg, m.id)
		if err != nil {
			m.Fatal(err)
		}
		isOver := false
		switch v.Status {
		case journal.RunDone:
			if m.locked(func() { isOver = m.working == 0 && m.fault == "" && time.Now().After(m.hangs) }); isOver && m.areStopped(v) {
				if quiet++; quiet == 2 && m.seeds[0]%2 == 0 && m.reset() {
					quiet = 0
				}
				continue
			}
		case journal.RunFailed:
			m.repair(v)
		case journal.RunWaiting:
			if slices.ContainsFunc(v.Waits, func(w journal.Waiting) bool { return w.Key == "ok#0" }) {
				m.answer()
			}
		case journal.RunChanged, journal.RunCancelled:
			asks := false
			m.locked(func() {
				if asks = v.Err != nil && strings.Contains(v.Err.Code, journal.CodeUnsettled) && m.mayAsk(); !asks {
					m.lie("an order ends, and nobody asked for it", "%s: %+v", v.Status, v.Err)
				}
			})
			if asks {
				m.repair(v)
			}
		}
		quiet = 0
		m.locked(func() {
			if tick > 150 && m.host.Hang == nil || tick > 600 {
				m.lie("an order comes to no end", "it is %s", v.Status)
			}
			isOver = m.fault != ""
		})
		if isOver {
			return
		}
	}
	m.hold()
}

// repair resets an order that failed or asks, as any operator may, and when none may any more from the call that failed
// or that asks.
func (m *repairLife) repair(v journal.View) {
	if v.Status == journal.RunFailed && (v.Err == nil || !strings.Contains(v.Err.Msg, errRepairNo.Error())) {
		m.locked(func() { m.lie("an order fails on an error that nothing in it made", "%+v", v.Err) })
		return
	}
	if m.reset() {
		return
	}
	m.resets.Lock()
	defer m.resets.Unlock()
	now, err := m.st.View(bg, m.id)
	if err != nil {
		m.Fatal(err)
	}
	if now.Status != v.Status || now.Attempt != v.Attempt {
		return
	}
	req := journal.ResetRequest{From: now.Anchor}
	err = errors.New("it asks about a parcel")
	if now.Status == journal.RunFailed {
		back := m.willReset(req)
		if err = m.resetNow(now, req); err != nil {
			m.locked(back)
		}
	}
	if asks := false; err != nil {
		if m.locked(func() { asks = m.mayAsk() }); asks { // a person looked at the provider, and says yes to one more parcel
			if now.Status == journal.RunChanged {
				req.From = "ship#0"
			}
			req.NextKey = []string{"ship#0"}
			m.willReset(req)
			err = m.resetNow(now, req)
		}
	}
	if err != nil {
		m.refused(now, req, err)
		return
	}
	m.locked(func() {
		m.done[now.Attempt+1] = req
		m.say("the order is repaired: %+v", req)
	})
}

func (m *repairLife) areStopped(v journal.View) bool {
	all := slices.Clone(v.Children)
	for _, p := range v.Past {
		all = append(all, p.Children...)
	}
	for _, l := range all {
		kid, err := m.st.View(bg, l.Run)
		if err != nil {
			m.Fatal(err)
		}
		if !kid.Status.Stopped() {
			return false
		}
	}
	return true
}

// hold holds an order that is done to what was done, and gives it back.
func (m *repairLife) hold() {
	m.locked(func() { m.isOver = true })
	v, err := m.st.View(bg, m.id)
	if err != nil {
		m.Fatal(err)
	}
	var end RepairEnd
	if err := json.Unmarshal(v.Output, &end); err != nil {
		m.Fatal(err)
	}
	m.locked(func() {
		m.say("the order is done: %+v", end)
		for call, name := range map[string]string{"charge": end.Charge, "ship": end.Parcel, "job": string(end.Job), "mail": end.Mail} {
			if e := m.effects[name]; e == nil || e.call != call {
				m.lie("an order is done, and what it names was not done", "%s: %q", call, name)
			}
		}
		if len(m.done) != v.Attempt-1 {
			m.lie("an order has another number of attempts than resets", "attempt %d, %d resets", v.Attempt, len(m.done))
		}
		if end.Yes == 0 {
			m.lie("a yes with nothing in it counts", "%+v", end)
		}
		m.holdLine(v, end.Parcel)
		m.holdYes(v, end.Yes)
		m.holdKeys(v)
	})
	var acts []undo.Action
	for _, call := range []string{"charge", "ship", "mail"} {
		a, _ := undo.Undoable(repairAct{m, call})
		acts = append(acts, a)
	}
	start, _ := undo.Undoable(repairStart{m})
	_, err = undo.Run(bg, m.st, m.id, append(acts, start))
	m.mu.Lock()
	defer m.mu.Unlock()
	m.say("undo: %v", err)
	switch {
	case errors.Is(err, undo.ErrNotCovered):
		m.count[repairRefused]++
		return
	case err != nil:
		m.lie("undo fails on an order that is over", "%v", err)
		return
	}
	for name, e := range m.effects {
		if len(e.backs) != 1 {
			m.lie("undo says that all is back, and something stands", "%s: %s", e.call, name)
		}
	}
	if len(m.done) > 0 {
		m.count[repairUndone]++
	}
}
