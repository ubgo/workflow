package lives

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The ways of a run to wait.
const (
	waitPlain  = "a Wait"
	waitSince  = "a Wait with SinceReached"
	waitLook   = "a look"
	waitSelect = "a Select"
	waitSleep  = "a Sleep"
)

var allWaits = []string{waitPlain, waitSince, waitLook, waitSelect, waitSleep}

// waitTime is the time that each of them gets, but for a look.
const waitTime = time.Hour

const silence = "" // what a wait heard whose time was over

var (
	isYes = workflow.NewSignal[string]("yes")
	isNo  = workflow.NewSignal[string]("no")
)

// The calls of the run, in order. It pays with what each wait heard.
var waitCalls = []string{"hold", "first", "pay-first", "second", "pay-second"}

// The moments at which a signal may come. Those of an attempt that a reset began have the
// first one before the attempt.
const (
	beforeFirst = iota
	atFirst
	beforeSecond
	atSecond
	allMoments
)

// letter is a signal as its sender has it.
type letter struct {
	id, name string
	at       time.Time
	took     string // the call of this attempt that took it, "" for none
	gone     bool   // a reset with DropSignals left it with an old attempt
	inTime   bool   // it came while a wait for it stood open, which took it or would have: it passes SinceReached
}

// waitLife is one life of a run that waits twice, over resets. It says of each wait what it
// must hear, and holds the library to it.
type waitLife struct {
	testing.TB
	st        WordStore
	r         *rand.Rand
	deaths    *rand.Rand
	between   *rand.Rand // whether an operator is faster than the pass that a signal wakes
	resets    int        // how many resets may still come
	isOpen    bool       // the attempt ended at a wait, whose signal no pass has read yet
	id        workflow.RunID
	kinds     map[string]string // by call
	comes     [allMoments]bool  // whether a signal comes at the moment of this attempt
	letters   []*letter
	heard     map[string]string    // by call: what the body heard in this attempt
	taken     map[string]*letter   // by call that is decided in this attempt: nil when its time was over
	reached   map[string]time.Time // by call: when it was reached in this attempt
	before    map[string]string    // by call that runs again: what it heard the last time
	planned   map[string]string    // by call that runs again: the signal that the plan names
	plannedAt time.Time            // when it was made
	keys      map[string]string    // by call and input of a payment
	isPlayed  map[int]bool         // the moments of this attempt that are over
	log       []string
	fault     string
	how       string
	count     map[string]int
}

// Waits is the life of a run that waits twice and is started again from any of its calls. Its
// store must not know run yet. Every pair of waits is met by every choice of when signals come
// in the first attempt, and by a reset from every call: 1600 lives.
func Waits(t testing.TB, st WordStore, run workflow.RunID, seed int64) Life {
	draw := seedDraw(spread(seed, 1600))
	m := &waitLife{
		TB: t, st: st, id: run,
		r: rand.New(rand.NewSource(seed)), deaths: rand.New(rand.NewSource(seed)), between: rand.New(rand.NewSource(seed + 3)), resets: 3,
		kinds: map[string]string{"first": allWaits[draw(5)], "second": allWaits[draw(5)]},
		keys:  map[string]string{}, count: map[string]int{},
	}
	from := waitCalls[draw(4)]
	for i := range m.comes {
		m.comes[i] = draw(2) == 1
	}
	m.begins()
	m.say("seed %d: first %s, second %s, signals at %v", seed, m.kinds["first"], m.kinds["second"], m.comes)
	m.play()
	for m.resets > 0 && m.fault == "" {
		m.resets--
		if !m.isOpen && m.r.Intn(3) == 0 {
			m.send("after the end")
		}
		drops := m.r.Intn(3) == 0
		if m.isOpen {
			from, drops = pick(m.between, m.reachedCalls()...), m.between.Intn(3) == 0
			m.count[resetBeforePass]++
		}
		m.reset(from, drops)
		from = waitCalls[m.r.Intn(len(waitCalls))]
	}
	life := Life{Log: m.log, Count: m.count}
	if m.fault != "" {
		m.count[m.fault]++
		life.Faults = map[string]string{m.fault: m.how + "\n" + strings.Join(m.log, "\n")}
	}
	return life
}

// WaitStories are what some life of a thousand must have come to.
func WaitStories() (out []string) {
	for _, kind := range allWaits {
		out = append(out, "a reset runs "+kind+" again")
		if kind == waitSleep {
			continue
		}
		out = append(out, kind+" took a signal", kind+" heard nothing in time", kind+" got its answer again")
	}
	return append(out, resetBeforePass, resetTwice, offerTakenBack, "a signal was dropped by a reset", "a signal was sent twice", "a signal came too late")
}

const (
	resetBeforePass = "a run was reset before a pass read the signal that had come"
	resetTwice      = "a run was reset a second time before a pass began"
	offerTakenBack  = "a reset takes back an offer that nobody read"
)

// reachedCalls are the calls that the attempt has come to.
func (m *waitLife) reachedCalls() (all []string) {
	for _, r := range m.view().Records {
		if id := strings.TrimSuffix(r.Key, "#0"); slices.Contains(waitCalls, id) {
			all = append(all, id)
		}
	}
	return all
}

func (m *waitLife) say(format string, a ...any) { m.log = append(m.log, fmt.Sprintf(format, a...)) }

func (m *waitLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

// begins is what holds for one attempt alone.
func (m *waitLife) begins() {
	m.isPlayed, m.heard, m.reached = map[int]bool{}, map[string]string{}, map[string]time.Time{}
	if m.taken == nil {
		m.taken = map[string]*letter{}
	}
}

// send lets a signal come now. A sender may say it twice.
func (m *waitLife) send(when string) {
	l := &letter{id: fmt.Sprintf("letter-%d", len(m.letters)), name: isYes.Name()}
	if m.r.Intn(4) == 0 {
		l.name = isNo.Name()
	}
	m.letters = append(m.letters, l)
	m.st.Clock.Pass(time.Minute) // no two things come at one time
	l.at = m.st.Clock.Now()
	m.deliver(l)
	m.st.Clock.Pass(time.Minute)
	m.say("  %s comes, a %s, %s", l.id, l.name, when)
	if old := m.letters[m.r.Intn(len(m.letters))]; m.r.Intn(3) == 0 {
		m.deliver(old)
		m.count["a signal was sent twice"]++
		m.say("  %s comes again", old.id)
	}
}

func (m *waitLife) deliver(l *letter) {
	rec := journal.Record{ID: l.name, Output: []byte(`"` + l.id + `"`), DeliveryID: l.id, At: m.st.Clock.Now()}
	if _, err := m.st.Deliver(bg, m.id, rec); err != nil {
		m.Fatal(err, m.log)
	}
}

// moment sends the signal that comes at this moment of the attempt, once.
func (m *waitLife) moment(at int, when string) {
	if !m.isPlayed[at] && m.comes[at] {
		m.send(when)
	}
	m.isPlayed[at] = true
}

func (m *waitLife) flow() workflow.Flow[string, string] {
	return workflow.Define("asks", func(ctx workflow.Ctx, _ string) (string, error) {
		if err := m.pay(ctx, "hold", "", beforeFirst); err != nil {
			return "", err
		}
		first, err := m.wait(ctx, "first")
		if err != nil {
			return "", err
		}
		if err := m.pay(ctx, "pay-first", first, beforeSecond); err != nil {
			return "", err
		}
		second, err := m.wait(ctx, "second")
		if err != nil {
			return "", err
		}
		if err := m.pay(ctx, "pay-second", second, allMoments); err != nil {
			return "", err
		}
		return "", errors.New("no courier")
	}, workflow.Accepts(isYes, isNo))
}

// pay is a call with a key, which is made of what a wait heard. A signal may come meanwhile.
func (m *waitLife) pay(ctx workflow.Ctx, id, input string, at int) error {
	_, err := workflow.Do(ctx, id, provider{true, func(ctx context.Context, _ string) (string, error) {
		what, key := id+" with "+input, callKey(ctx)
		if was, ok := m.keys[what]; ok && was != key {
			m.lie("the same payment has another key after a reset", "%s: first %s, then %s", what, was, key)
		}
		for other, was := range m.keys {
			if other != what && was == key {
				m.lie("two payments have one key", "%s and %s", other, what)
			}
		}
		m.keys[what] = key
		if at < allMoments {
			m.moment(at, "while "+id+" runs")
		}
		return "", nil
	}}, input)
	return err
}

func (m *waitLife) wait(ctx workflow.Ctx, id string) (string, error) {
	var got string
	var err error
	switch m.kinds[id] {
	case waitPlain:
		got, err = workflow.Wait(ctx, id, isYes, workflow.Timeout(waitTime))
	case waitSince:
		got, err = workflow.Wait(ctx, id, isYes, workflow.Timeout(waitTime), workflow.SinceReached())
	case waitLook:
		got, err = workflow.Wait(ctx, id, isYes, workflow.Timeout(-1))
	case waitSelect:
		same := func(_ workflow.Ctx, v string) (string, error) { return v, nil }
		got, err = workflow.Select(ctx, id, workflow.On(isYes, same), workflow.On(isNo, same),
			workflow.OnTimeout(waitTime, func(workflow.Ctx) (string, error) { return silence, nil }))
	case waitSleep:
		err = workflow.Sleep(ctx, id, waitTime)
	}
	if errors.Is(err, workflow.ErrTimeout) {
		got, err = silence, nil
	}
	if err != nil {
		return "", err
	}
	if was, ok := m.heard[id]; ok && was != got {
		m.lie(m.kinds[id]+" says something else on a later pass", "%s: first %q, then %q", id, was, got)
	}
	m.heard[id] = got
	return got, nil
}

// play is one attempt of the run, to its end, or until an operator comes before the pass that a signal wakes.
func (m *waitLife) play() {
	m.isOpen = false
	for range 100 {
		var st journal.InlineStore = m.st.InlineStore
		if m.st.Forget != nil && m.deaths.Intn(3) == 0 {
			st = &dyingStore{InlineStore: st, left: 1 + m.deaths.Intn(12)}
		}
		_, err := workflow.RunInline(bg, m.flow(), "", workflow.Store(st), workflow.Clock(m.st.Clock), workflow.RunIDOf(m.id))
		if errors.Is(err, errDied) {
			m.say("the process dies")
			m.count["a process died"]++
			m.st.Forget()
			continue
		}
		v := m.view()
		m.hold(v)
		switch {
		case m.fault != "":
			return
		case errors.Is(err, workflow.ErrWaiting) && len(v.Waits) > 0:
			n := len(m.letters)
			m.passTime(v)
			if m.isOpen = len(m.letters) > n && m.resets > 0 && m.between.Intn(3) == 0; m.isOpen {
				if m.between.Intn(3) == 0 {
					m.send("before a pass read the one before it")
				}
				return
			}
			continue
		case v.Status != journal.RunFailed || !strings.Contains(fmt.Sprint(err), "no courier"):
			m.Fatal(v.Status, err, m.log)
		}
		m.say("the run ends: %v", err)
		return
	}
	m.lie("the run waits for ever", "%v", m.view().Waits)
}

// passTime lets something come for the wait that the run is at, or its time go by.
func (m *waitLife) passTime(v journal.View) {
	id := strings.TrimSuffix(v.Waits[0].Key, "#0")
	at := atFirst
	if id == "second" {
		at = atSecond
	}
	if m.comes[at] && !m.isPlayed[at] {
		if m.r.Intn(3) > 0 {
			m.moment(at, "while "+id+" waits")
			return
		}
		m.st.Clock.Pass(2 * waitTime)
		m.count["a signal came too late"]++
		m.moment(at, "after the time of "+id)
		return
	}
	m.isPlayed[at] = true
	m.say("  the time of %s goes by", id)
	m.st.Clock.Pass(2 * waitTime)
}

func (m *waitLife) view() journal.View {
	v, err := m.st.View(bg, m.id)
	if err != nil {
		m.Fatal(err, m.log)
	}
	return v
}

// hold holds the history to what each wait must have heard.
func (m *waitLife) hold(v journal.View) {
	for _, l := range m.letters {
		if !l.gone && !slices.ContainsFunc(v.Records, l.is) {
			m.lie("a signal is lost", "%s; the run has %v", l.id, signalsOf(v))
		}
	}
	for _, id := range []string{"first", "second"} {
		i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == id+"#0" })
		if i < 0 || m.fault != "" {
			return
		}
		r := v.Records[i]
		if at := r.Started; m.kinds[id] != waitLook && !r.WakeAt.Equal(at.Add(waitTime)) {
			m.lie(m.kinds[id]+" does not count its time from when it was reached", "reached %v, until %v", at, r.WakeAt)
		}
		if at, ok := m.reached[id]; ok && !at.Equal(r.Started) {
			m.lie(m.kinds[id]+" begins to wait a second time in an attempt", "%v and then %v", at, r.Started)
		}
		m.reached[id] = r.Started
		if r.Status == journal.StatusDone {
			m.holdDone(v, id, r)
		} else if l := m.next(id, r, m.st.Clock.Now()); l != nil {
			m.lie(m.kinds[id]+" waits, and its signal is there", "%s: %s", id, l.id)
		}
	}
}

func (l *letter) is(r journal.Record) bool {
	return r.Kind == journal.KindSignal && r.DeliveryID == l.id
}

func signalsOf(v journal.View) (out []string) {
	for _, r := range v.Records {
		if r.Kind == journal.KindSignal {
			out = append(out, r.DeliveryID)
		}
	}
	return out
}

// holdDone holds a wait that is decided.
func (m *waitLife) holdDone(v journal.View, id string, r journal.Record) {
	var got *letter
	for _, l := range m.letters {
		if i := slices.IndexFunc(v.Records, l.is); i >= 0 && r.Took != "" && v.Records[i].Key == r.Took {
			got = l
		}
	}
	name, kind := nameOf(got), m.kinds[id]
	if was, isDecided := m.taken[id]; isDecided {
		if was != got {
			m.lie(kind+" is decided a second time", "%s: %q, and then %q", id, nameOf(was), name)
		}
		return
	}
	m.say("  %s hears %q", id, name)
	if got == nil && r.Ended.Before(r.WakeAt) {
		m.lie(kind+" ends before its time is over", "%s: %v, and its time is over at %v", id, r.Ended, r.WakeAt)
	}
	if was, isAgain := m.before[id]; isAgain && was != silence && m.isAsBefore(id) {
		if name != was {
			m.lie(kind+" does not get the answer again that it took the last time", "%s: %q, and it took %q", id, name, was)
		}
		m.count[kind+" got its answer again"]++
	}
	if says, ok := m.planned[id]; ok && kind != waitSince && says != name && (says != "" || got.isOlderThan(m.plannedAt)) {
		m.lie("the plan names another signal for "+kind, "%s: %q, and it took %q", id, says, name)
	}
	if want := m.next(id, r, r.Ended); want != got {
		m.lie(kind+" hears something else than it must", "%s: %q, and it must hear %q", id, name, nameOf(want))
	}
	if m.taken[id] = got; got != nil {
		got.took = id
		m.count[kind+" took a signal"]++
	} else {
		m.count[kind+" heard nothing in time"]++
	}
}

func nameOf(l *letter) string {
	if l == nil {
		return silence
	}
	return l.id
}

func (l *letter) isOlderThan(t time.Time) bool { return l != nil && l.at.Before(t) }

// isAsBefore reports whether each wait before this one that ran again heard the same as in the
// attempt before.
func (m *waitLife) isAsBefore(id string) bool {
	was, isAgain := m.before["first"]
	return id == "first" || !isAgain || nameOf(m.taken["first"]) == was
}

// next is the signal that the wait takes, of those that came until then: the oldest that no
// wait has, that came in time, and with SinceReached one that did not come before the wait.
func (m *waitLife) next(id string, r journal.Record, until time.Time) *letter {
	kind := m.kinds[id]
	if kind == waitSleep {
		return nil
	}
	for _, l := range m.letters {
		switch {
		case l.took != "" || l.gone || l.at.After(until):
		case kind != waitSelect && l.name != isYes.Name():
		case kind != waitLook && !l.at.Before(r.WakeAt):
		case kind == waitSince && l.at.Before(r.Reached) && !l.inTime:
		default:
			return l
		}
	}
	return nil
}

// reset starts the run again from the call, and plays the next attempt.
func (m *waitLife) reset(from string, drops bool) {
	req := journal.ResetRequest{From: from + "#0", DropSignals: drops}
	v := m.view()
	plan, err := journal.PlanReset(v, req, func(id workflow.RunID) (journal.View, error) { return m.st.View(bg, id) })
	if err != nil {
		m.lie("the plan refuses a reset", "from %s: %v", from, err)
		return
	}
	m.say("reset from %s, drop signals %v", from, drops)
	last := m.before
	m.before, m.planned, m.plannedAt = map[string]string{}, map[string]string{}, m.st.Clock.Now()
	for _, id := range []string{"first", "second"} {
		if slices.Index(waitCalls, id) >= slices.Index(waitCalls, from) {
			m.runsAgain(id, drops, last)
		}
	}
	for _, l := range m.letters {
		if drops && l.took == "" && l.inTime { // it was offered, and no wait read it: the offer is taken back
			l.inTime = false
			m.count[offerTakenBack]++
		}
	}
	for _, c := range plan.Again { // of the first of them: what the others take hangs on it
		if id := strings.TrimSuffix(c.Key, "#0"); (c.Kind == journal.KindWait || c.Kind == journal.KindSelect) && len(m.planned) == 0 {
			m.planned[id] = ""
			if i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return c.Signal != "" && r.Key == c.Signal }); i >= 0 {
				m.planned[id] = v.Records[i].DeliveryID
			}
		}
	}
	if err := m.startAgain(req); err != nil {
		m.lie("the plan takes a reset that the store refuses", "%v", err)
		return
	}
	m.keepHeard()
	for i := range m.comes {
		m.comes[i] = m.r.Intn(3) == 0
	}
	if calls := m.reachedCalls(); len(calls) > 0 && m.resets > 0 && m.between.Intn(4) == 0 {
		m.resets--
		m.count[resetTwice]++
		m.reset(pick(m.between, calls...), m.between.Intn(2) == 0)
		return
	}
	m.moment(beforeFirst, "before the attempt begins")
	m.play()
}

// runsAgain is a wait that the reset moves to the history. One that this attempt did not come to has to hear what it
// heard in the last one that did.
func (m *waitLife) runsAgain(id string, drops bool, last map[string]string) {
	m.count["a reset runs "+m.kinds[id]+" again"]++
	l, isDecided := m.taken[id]
	if at, ok := m.reached[id]; ok && !isDecided && !drops && m.kinds[id] != waitSleep {
		for _, l := range m.letters { // it stood open: the first that came for it is its own, and no pass was there to take it
			isFor := l.name == isYes.Name() || m.kinds[id] == waitSelect
			if isFor && l.took == "" && !l.gone && !l.at.Before(at) && l.at.Before(at.Add(waitTime)) {
				l.inTime = true
				break
			}
		}
	}
	_, isReached := m.reached[id]
	was, isKnown := last[id]
	switch {
	case drops:
	case isDecided || isReached:
		m.before[id] = nameOf(l)
	case isKnown:
		m.before[id] = was
	}
	delete(m.taken, id)
	switch {
	case l == nil:
	case drops:
		l.gone = true
		m.count["a signal was dropped by a reset"]++
	default:
		l.took, l.inTime = "", l.inTime || !l.at.Before(m.reached[id])
	}
}

// keepHeard begins an attempt: of the waits that stay it holds what they heard.
func (m *waitLife) keepHeard() {
	heard, reached := m.heard, m.reached
	m.begins()
	for id := range m.taken {
		m.heard[id], m.reached[id] = heard[id], reached[id]
	}
}

func (m *waitLife) startAgain(req journal.ResetRequest) error {
	begun, err := m.st.Begin(bg, journal.BeginRequest{Run: m.id, Operator: true, Now: m.st.Clock.Now()})
	if err != nil {
		return err
	}
	req.Now, req.Inline = m.st.Clock.Now(), true
	_, err = m.st.Reset(bg, m.id, begun.Lease, req)
	return err
}
