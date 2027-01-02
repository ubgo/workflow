package lives

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// What the bank says to the charge of a branch.
const (
	saysYes  = iota
	saysLost // it is made, and there is no answer
	saysNo
	allSays
)

// Who gives the charges of two branches back.
const (
	backByNobody = "nobody"
	backByBody   = "the body, after both"
	backByItself = "each branch"
	backByOther  = "the other branch"
	backUnheard  = "each branch, and one hears nothing"
)

var branchBacks = []string{backByNobody, backByBody, backByItself, backByOther, backUnheard}

// The orders in which two calls at one time begin (+) and end (-).
var branchOrders = [][]string{
	{"a+", "b+", "a-", "b-"}, {"a+", "b+", "b-", "a-"}, {"b+", "a+", "a-", "b-"}, {"b+", "a+", "b-", "a-"},
	{"a+", "a-", "b+", "b-"}, {"b+", "b-", "a+", "a-"},
}

var branchIDs = []string{"a", "b"}

// branchOrdersOfAll is how many lives the table of Branches has.
const branchOrdersOfAll = 3 * 3 * 6 * 9 * 2 * 4

// branchCharge is a charge as the bank has it.
type branchCharge struct {
	id, key string
	back    int
}

// moments are the events of one pass, by name: each channel is closed when it was.
type moments struct {
	order []string
	was   map[string]chan struct{}
	died  chan struct{} // the process is dead: nobody waits for anybody
}

// branchLife is one life of a run that charges in two branches at one time.
type branchLife struct {
	testing.TB
	st      WordStore
	r       *rand.Rand
	deaths  *rand.Rand
	id      workflow.RunID
	who     string   // gives back
	whoLate bool     // only from the second attempt on
	order   []string // of the events of this attempt
	waits   bool     // the body waits for a signal beside its branches
	attempt int
	says    map[string]int  // by branch, in this attempt
	saved   map[string]bool // the calls that the history had when the pass began
	hadWord bool            // the signal was sent
	mu      sync.Mutex      // guards all below, and the moments of a pass: two branches meet there
	atWork  int
	charges []*branchCharge
	refunds map[string]bool   // by key
	lost    map[string]string // by key of a request whose answer never came: the branch it is of
	heardOf map[string]bool   // the keys of the charges that the run was told of, in whichever attempt
	unclear map[string]bool   // by branch and attempt: isUnclear, as it was at the end of the attempt
	asked   map[string]string // by call that was made in this attempt: its key
	keys    map[string]string // by call: the key it had last
	heard   map[string]string // by branch: what the body heard in this attempt
	log     []string
	fault   string
	how     string
	count   map[string]int
}

// Branches is the life of a run that charges in two branches at the same time, and is
// started again from the call of either. The seed names what the bank says to both, the order
// in which they begin and end, who gives back, whether the body waits beside them, and the
// first reset: 3888 lives. No time passes: a call waits for the other one's event.
func Branches(t testing.TB, st WordStore, run workflow.RunID, seed int64) Life {
	draw := seedDraw(spread(seed, branchOrdersOfAll))
	m := &branchLife{
		TB: t, st: st, id: run,
		r: rand.New(rand.NewSource(seed)), deaths: rand.New(rand.NewSource(seed)),
		says:    map[string]int{"a": draw(allSays), "b": draw(allSays)},
		order:   branchOrders[draw(len(branchOrders))],
		refunds: map[string]bool{}, lost: map[string]string{}, heardOf: map[string]bool{}, unclear: map[string]bool{},
		keys: map[string]string{}, count: map[string]int{},
	}
	who := draw(2*len(branchBacks) - 1)
	m.who, m.whoLate = branchBacks[who%len(branchBacks)], who >= len(branchBacks)
	if m.whoLate { // nobody gives back, whenever it begins
		m.who = branchBacks[who-len(branchBacks)+1]
	}
	m.waits = draw(2) == 1
	from, newKey := branchIDs[draw(2)], draw(2) == 1
	m.say("seed %d: the bank says %v, in the order %v; %s gives back, only after a reset %v; the body waits %v",
		seed, m.says, m.order, m.who, m.whoLate, m.waits)
	m.play()
	for range 3 {
		if m.fault != "" || !m.reset(from, newKey) {
			break
		}
		from, newKey = pick(m.r, branchIDs...), m.r.Intn(3) == 0
	}
	if m.fault == "" {
		m.settle()
	}
	life := Life{Log: m.log, Count: m.count}
	if m.fault != "" {
		m.count[m.fault]++
		life.Faults = map[string]string{m.fault: m.how + "\n" + strings.Join(m.log, "\n")}
	}
	return life
}

// BranchStories are what some life of a thousand must have come to.
func BranchStories() (out []string) {
	for _, who := range branchBacks[1:] {
		out = append(out, "given back by "+who)
	}
	return append(out,
		"two charges at work at one time", "a branch failed while the charge of the other was at work",
		"a signal came while a branch was at work", "a reset kept the charge of the other branch", "a new key for one of two branches",
		"a reset was refused, since something was given back", "a reset from a refund that nobody heard of",
		"a plan warned of a second charge under a new key",
		"undone at the end", allClear, "something stands",
	)
}

func (m *branchLife) say(format string, a ...any) {
	m.log = append(m.log, fmt.Sprintf(format, a...))
}

func (m *branchLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

// await waits until all that comes before the event in the order of the attempt was.
func (n *moments) await(event string) {
	n.awaitAll(n.order[:slices.Index(n.order, event)]...)
}

func (n *moments) awaitAll(events ...string) {
	for _, before := range events {
		select {
		case <-n.was[before]:
		case <-n.died:
			return
		}
	}
}

// happens says that the event was, if nobody said so before.
func (m *branchLife) happens(n *moments, event string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	select {
	case <-n.was[event]:
	default:
		close(n.was[event])
	}
}

// madeCall is a charge that a branch asked for and that stands, or may.
type madeCall struct {
	ref  workflow.CallRef
	made bool
}

func (m *branchLife) flow(n *moments) workflow.Flow[string, string] {
	return workflow.Define("two-at-once", func(ctx workflow.Ctx, _ string) (string, error) {
		who := m.who
		if m.whoLate && m.attempt == 1 {
			who = backByNobody
		}
		toOther := make(chan madeCall, 1)
		a := workflow.Go(ctx, func(ctx workflow.Ctx) (madeCall, error) { return m.branch(ctx, n, "a", who, toOther) })
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (madeCall, error) { return m.branch(ctx, n, "b", who, toOther) })
		if m.waits {
			if !m.saved["word"] { // with both calls begun: a seed is the same life each time, but that a refund may come before the wait or after it
				n.awaitAll("a+", "b+")
			}
			if _, err := workflow.Wait(ctx, "word", isYes); err != nil {
				return "", err
			}
		}
		gotA, _ := a.Get(ctx)
		gotB, _ := b.Get(ctx)
		if who == backByBody {
			_ = m.refund(ctx, "a", gotA, who) // the run says itself what may still stand
			_ = m.refund(ctx, "b", gotB, who)
		}
		return "", workflow.Permanent(errors.New("no courier"))
	}, workflow.Accepts(isYes))
}

// branch charges, and gives back when that is its work.
func (m *branchLife) branch(ctx workflow.Ctx, n *moments, id, who string, toOther chan madeCall) (madeCall, error) {
	if !m.saved[id] { // the library holds a new call until the saved ones are reached: one of those waits for nobody
		n.await(id + "+")
	}
	number, err := workflow.Do(ctx, id, bankAct{name: "charge-" + id, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
		return m.charge(n, id, callKey(ctx))
	}}}, "")
	ref, ok := workflow.LastCall(ctx)
	if !ok {
		return madeCall{}, errors.New("a branch does not know its last call")
	}
	m.hears(id, ref, number, err)
	call := madeCall{ref, !workflow.IsPermanent(err)}
	m.happens(n, id+"+")
	if who == backByItself || who == backUnheard {
		if !m.saved[id+"-back"] { // a charge that a reset kept has its place in the order all the same
			n.await(id + "-")
		}
		err = errors.Join(err, m.refund(ctx, id, call, who))
	}
	m.happens(n, id+"-")
	switch {
	case who != backByOther:
	case id == "a":
		toOther <- call
	default:
		select {
		case other := <-toOther:
			err = errors.Join(err, m.refund(ctx, "a", other, who))
		case <-n.died:
		}
	}
	return call, err
}

// hears holds what a branch is told to the charge that it made, and to what it was told on an
// earlier pass.
func (m *branchLife) hears(id string, ref workflow.CallRef, number string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ref.Key() != id+"#0" {
		m.lie("LastCall in a branch names the call of another", "%s: %s", id, ref.Key())
	}
	if errors.Is(err, errDied) {
		return
	}
	if err == nil { // and so it is saved: a process that dies before that was told nothing
		m.heardOf[m.keys[id]] = true
	}
	got := "charge " + number
	mine := slices.IndexFunc(m.charges, func(c *branchCharge) bool { return c.id == id && c.key == m.keys[id] })
	if err == nil && number != fmt.Sprint(mine) {
		m.lie("a branch hears the answer to another call", "%s: charge %s, and its own is %d", id, number, mine)
	}
	if err != nil {
		got = fmt.Sprintf("an error, permanent %v", workflow.IsPermanent(err))
	}
	if was, ok := m.heard[id]; ok && was != got {
		m.lie("a branch hears something else on a later pass", "%s: first %s, then %s", id, was, got)
	}
	m.heard[id] = got
}

// charge is the request of a branch. It is at work from its first event to its second.
func (m *branchLife) charge(n *moments, id, key string) (string, error) {
	m.mu.Lock()
	m.asksWith(id, key)
	m.atWork++
	if m.atWork == 2 {
		m.count["two charges at work at one time"]++
	}
	out, err := m.answer(id, key)
	sends := m.waits && !m.hadWord && id == "a"
	if sends {
		m.count["a signal came while a branch was at work"]++
		m.sendWord()
	}
	m.mu.Unlock()
	m.happens(n, id+"+")
	n.await(id + "-")
	m.mu.Lock()
	defer m.mu.Unlock()
	m.atWork--
	if err != nil && m.atWork > 0 {
		m.count["a branch failed while the charge of the other was at work"]++
	}
	return out, err
}

// asksWith notes a request, and holds its key. m.mu is held.
func (m *branchLife) asksWith(call, key string) {
	if was, ok := m.asked[call]; ok && was != key {
		m.lie("a call has two keys in one attempt", "%s: %s, then %s", call, was, key)
	}
	for other, k := range m.keys {
		if other != call && k == key {
			m.lie("two calls have one key", "%s and %s", other, call)
		}
	}
	m.asked[call], m.keys[call] = key, key
}

// answer is what the bank says. m.mu is held.
func (m *branchLife) answer(id, key string) (string, error) {
	n := slices.IndexFunc(m.charges, func(c *branchCharge) bool { return c.key == key })
	says := m.says[id]
	if n < 0 && says == saysNo {
		m.say("  %s: declined", id)
		return "", errNo
	}
	if n < 0 {
		n, m.charges = len(m.charges), append(m.charges, &branchCharge{id: id, key: key})
	}
	if m.charges[n].back > 0 {
		m.lie("a charge that was given back is asked for again under its key", "%s: charge %d", id, n)
	}
	if says == saysLost {
		m.lost[key] = id
		m.say("  %s: charge %d made, and no answer", id, n)
		return "", errLost
	}
	delete(m.lost, key)
	m.say("  %s: charge %d made", id, n)
	return fmt.Sprint(n), nil
}

// refund gives back what the branch id did, by whoever has the ctx.
func (m *branchLife) refund(ctx workflow.Ctx, id string, of madeCall, who string) error {
	if !of.made {
		return nil
	}
	call := id + "-back"
	pay := func(ctx context.Context, _ string) (string, error) {
		m.mu.Lock()
		defer m.mu.Unlock()
		key := callKey(ctx)
		m.asksWith(call, key)
		m.giveBack(key, func(c *branchCharge) bool { return c.key == m.keys[id] })
		m.count["given back by "+who]++
		if who == backUnheard && id == "a" && m.attempt <= 2 {
			m.lost[key] = id
			m.say("  refund of %s, and no answer", id)
			return "", errLost
		}
		delete(m.lost, key)
		m.say("  refund of %s", id)
		return "back", nil
	}
	_, err := workflow.Do(workflow.Compensating(ctx, of.ref), call, bankAct{name: "refund", provider: provider{true, pay}}, "")
	return err
}

// giveBack is one refund at the bank, which knows a key that it had. m.mu is held.
func (m *branchLife) giveBack(key string, of func(*branchCharge) bool) {
	if m.refunds[key] {
		return
	}
	m.refunds[key] = true
	for i, c := range m.charges {
		if !of(c) {
			continue
		}
		if c.back++; c.back > 1 {
			m.lie("a charge is given back twice", "charge %d of %s", i, c.id)
		}
	}
}

func (m *branchLife) sendWord() {
	m.hadWord = true
	rec := journal.Record{ID: isYes.Name(), Output: []byte(`"go"`), DeliveryID: "word", At: m.st.Clock.Now()}
	if _, err := m.st.Deliver(bg, m.id, rec); err != nil {
		m.Error(err)
	}
	m.say("  the signal comes")
}

// play is one attempt of the run, to its end.
func (m *branchLife) play() {
	m.attempt++
	m.asked, m.heard = map[string]string{}, map[string]string{}
	waited := 0
	for range 100 {
		m.saved = map[string]bool{}
		if v, err := m.st.View(bg, m.id); err == nil {
			for _, r := range v.Records {
				m.saved[strings.TrimSuffix(r.Key, "#0")] = true
			}
		}
		n := &moments{order: m.order, was: map[string]chan struct{}{}, died: make(chan struct{})}
		for _, e := range m.order {
			n.was[e] = make(chan struct{})
		}
		m.atWork = 0
		var st journal.InlineStore = m.st.InlineStore
		if m.st.Forget != nil && m.deaths.Intn(3) == 0 {
			st = &dyingStore{InlineStore: st, left: 1 + m.deaths.Intn(12), died: sync.OnceFunc(func() { close(n.died) })}
		}
		_, err := workflow.RunInline(bg, m.flow(n), "", workflow.Store(st), workflow.Clock(m.st.Clock), workflow.RunIDOf(m.id))
		if errors.Is(err, errDied) {
			m.say("the process dies")
			m.count["a process died"]++
			m.st.Forget()
			continue
		}
		if errors.Is(err, workflow.ErrWaiting) {
			if waited++; waited > 2 {
				m.lie("the body waits, and its signal is there", "%v", m.view().Waits)
				return
			}
			if !m.hadWord {
				m.sendWord()
			}
			continue
		}
		if s := m.view().Status; s != journal.RunFailed || !strings.Contains(fmt.Sprint(err), "no courier") {
			m.Fatal(s, err, m.log)
		}
		m.say("the run ends: %v", err)
		m.holdError(err)
		m.holdHistory()
		return
	}
	m.lie("the run comes to no end", "")
}

func (m *branchLife) view() journal.View {
	v, err := m.st.View(bg, m.id)
	if err != nil {
		m.Fatal(err, m.log)
	}
	return v
}

// stands reports whether a charge of the branch was not given back.
func (m *branchLife) stands(id string) bool {
	return slices.ContainsFunc(m.charges, func(c *branchCharge) bool { return c.id == id && c.back == 0 })
}

// isUnclear reports whether an answer about the branch never came. One to the same key, in
// whichever attempt, makes it clear; one to a new key says nothing of the old one.
func (m *branchLife) isUnclear(id string) bool {
	for _, of := range m.lost {
		if of == id {
			return true
		}
	}
	return false
}

// holdError holds what the run says of itself: which of the two may still stand.
func (m *branchLife) holdError(err error) {
	left := ownList(err.Error())
	isLeft := false
	for _, id := range branchIDs {
		isNamed := strings.Contains(left, id+"#0")
		switch {
		case m.stands(id) && !isNamed:
			m.lie("the run does not say which branch left something", "%s: %v", id, err)
		case isNamed && !m.stands(id) && !m.isUnclear(id):
			m.lie("the run says that a branch left something, and it did not", "%s: %v", id, err)
		}
		isLeft = isLeft || m.stands(id) || m.isUnclear(id)
	}
	switch {
	case !isLeft && !workflow.IsPermanent(err):
		m.lie("the run says no with nothing left, and its error is not permanent", "%v", err)
	case workflow.IsPermanent(err) && (m.stands("a") || m.stands("b")):
		m.lie("the error of the run is permanent, and a charge stands", "%v", err)
	}
	if isLeft {
		m.count["something stands"]++
	} else {
		m.count[allClear]++
	}
}

// holdHistory holds what Standings says of each branch. It has a line for each attempt that
// called or kept the call: that of an earlier one stays a maybe when the answer had not come
// by its end, also when a later attempt was told under the same key. And each line of a
// charge is a maybe while nobody knows of its refund.
func (m *branchLife) holdHistory() {
	inAttempt := func(id string, n int) string { return fmt.Sprintf("%s in attempt %d", id, n) }
	for _, id := range branchIDs {
		m.unclear[inAttempt(id, m.view().Attempt)] = m.isUnclear(id)
	}
	named := map[string]bool{}
	var all []journal.Standing
	if err := journal.Standings(m.read, m.id, func(s journal.Standing) error { all = append(all, s); return nil }); err != nil {
		m.Fatal(err, m.log)
	}
	for _, s := range all {
		id := strings.TrimSuffix(s.Record.Key, "#0")
		wasMade := slices.ContainsFunc(m.charges, func(c *branchCharge) bool { return c.id == id })
		isMaybe := s.Word == journal.UndoneUnknown || !s.Done && s.Word == ""
		switch {
		case !wasMade:
			m.lie("Standings names a branch that did nothing", "%s; it says %s", id, wordsOn(all))
		case isMaybe && !m.isUnclear(id) && !m.unclear[inAttempt(id, s.Attempt)]:
			m.lie("Standings says maybe of a branch where all is clear", "%s; it says %s", id, wordsOn(all))
		}
		named[id] = named[id] || s.Word != journal.UndoneDone
	}
	for _, id := range branchIDs {
		if m.stands(id) && !named[id] {
			m.lie("Standings does not say that the charge of a branch stands", "%s; it says %s", id, wordsOn(all))
		}
	}
}

func (m *branchLife) read(id workflow.RunID) (journal.View, error) { return m.st.View(bg, id) }

// reset starts the run again from the charge of a branch, or from a refund that nobody heard
// of when that is refused, and plays the next attempt. False: no reset is possible.
func (m *branchLife) reset(from string, newKey bool) bool {
	v := m.view()
	req := journal.ResetRequest{From: from + "#0"}
	if newKey {
		req.NextKey = []string{req.From}
	}
	plan, err := journal.PlanReset(v, req, m.read)
	if err != nil {
		if m.holdRefusal(v, req, err); m.fault != "" {
			return false
		}
		m.count["a reset was refused, since something was given back"]++
		i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Compensates != "" && r.Status == journal.StatusFailed })
		if i < 0 {
			return false
		}
		from, newKey, req = strings.TrimSuffix(v.Records[i].Key, "#0"), false, journal.ResetRequest{From: v.Records[i].Key}
		if plan, err = journal.PlanReset(v, req, m.read); err != nil {
			m.holdRefusal(v, req, err)
			m.count["a reset from a refund was refused, since the other branch was given back after it"]++
			return false
		}
		m.count["a reset from a refund that nobody heard of"]++
	}
	m.say("reset from %s, new key %v: keeps %v, notes %q, unknown %q", from, newKey, plan.Kept, plan.Notes, plan.Unknown)
	if m.holdNewKeyNote(from, newKey, plan); m.fault != "" {
		return false
	}
	if err := m.startAgain(req); err != nil {
		m.lie("the plan takes a reset that the store refuses", "%v", err)
		return false
	}
	if newKey {
		m.count["a new key for one of two branches"]++
	}
	for _, id := range branchIDs {
		if id != from && slices.Contains(plan.Kept, id+"#0") && m.stands(id) {
			m.count["a reset kept the charge of the other branch"]++
		}
		m.says[id] = m.r.Intn(allSays)
	}
	m.order = pick(m.r, branchOrders...)
	before := make(map[string]string)
	for call, key := range m.keys {
		before[call] = key
	}
	stood := map[string]bool{} // what the last request of the branch did, not one that a new key replaced
	for _, c := range m.charges {
		stood[c.id] = stood[c.id] || c.back == 0 && c.key == before[c.id]
	}
	m.play()
	if m.fault == "" {
		m.holdPlan(plan, before, stood, req.NextKey)
	}
	return m.fault == ""
}

// holdNewKeyNote holds the warning that a new key makes a second charge beside one that the call
// made, or may have, in whichever attempt and under whichever key: it comes with each of these, says
// that the charge is done when somebody heard so, and comes with no other.
func (m *branchLife) holdNewKeyNote(from string, newKey bool, plan journal.ResetPlan) {
	const isDone, isMaybe = "the call is done already", "nobody knows whether the call is done"
	warns := func(words string) bool {
		return slices.ContainsFunc(plan.Notes, func(n string) bool {
			return strings.HasPrefix(n, "NextKey gives "+from+"#0") && strings.Contains(n, words)
		})
	}
	isHeard := func(c *branchCharge) bool { return c.id == from && c.back == 0 && m.heardOf[c.key] }
	isWarned := warns(isDone) || warns(isMaybe)
	switch {
	case newKey && slices.ContainsFunc(m.charges, isHeard) && !warns(isDone):
		m.lie("the plan does not warn that a new key makes a second charge", "%s: %q", from, plan.Notes)
	case newKey && m.stands(from) && !isWarned:
		m.lie("the plan does not warn that a new key may make a second charge", "%s: %q", from, plan.Notes)
	case isWarned && !(newKey && (m.stands(from) || m.isUnclear(from))):
		m.lie("the plan warns of a second charge, and there is no first", "%s: %q", from, plan.Notes)
	case isWarned:
		m.count["a plan warned of a second charge under a new key"]++
	}
}

// holdRefusal holds a refused reset to what this life gave back: each compensation that the
// refusal names was sent, and the reset would go back over it or over what it gave back.
func (m *branchLife) holdRefusal(v journal.View, req journal.ResetRequest, refusal error) {
	from := v.Records[slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == req.From })]
	isKept := func(call string) bool {
		return slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == call && r.Seq < from.Seq })
	}
	wasSent := func(id string) bool { return m.refunds[m.keys[id+"-back"]] }
	var forward *journal.ForwardError
	switch {
	case errors.As(refusal, &forward) && len(forward.Why) > 0:
		for _, why := range forward.Why {
			id, _, isRefund := strings.Cut(why.Text, "-back#0")
			if !isRefund || !wasSent(id) || isKept(id+"#0") && isKept(id+"-back#0") {
				m.lie("a reset is refused for a refund that is not in its way", "from %s: %s", req.From, why.Text)
			}
		}
	default:
		m.lie("a reset is refused, and nothing is in its way", "from %s, new key %v: %v", req.From, req.NextKey, refusal)
	}
}

// holdPlan holds a plan to the attempt that it spoke of: which calls were made again, and
// with which keys. A branch keeps the key of what it did, whatever became of the other one.
func (m *branchLife) holdPlan(plan journal.ResetPlan, before map[string]string, stood map[string]bool, next []string) {
	again := map[string]journal.PlannedCall{}
	for _, c := range plan.Again {
		again[strings.TrimSuffix(c.Key, "#0")] = c
	}
	for call, key := range m.asked {
		p, isPlanned := again[call]
		if slices.Contains(plan.Kept, call+"#0") {
			m.lie("a call that the plan keeps is made again", "%s", call)
		}
		if isPlanned && p.NewKey != key {
			m.lie("the plan names another key than the call has", "%s: %s, and it is %s", call, p.NewKey, key)
		}
		isNext := slices.Contains(next, call+"#0")
		if stood[call] && !isNext && before[call] != key {
			m.lie("a branch asks for what it did under another key", "%s: %s, and then %s", call, before[call], key)
		}
		if isNext && before[call] == key {
			m.lie("a new key was asked for, and the call has the old one", "%s: %s", call, key)
		}
	}
	for _, id := range branchIDs {
		if _, isPlanned := again[id]; isPlanned && m.asked[id] == "" {
			m.lie("the plan says that a call is made again, and it is not", "%s", id)
		} else if !isPlanned && !slices.Contains(plan.Kept, id+"#0") {
			m.lie("the plan says nothing of a branch", "%s", id)
		}
	}
}

func (m *branchLife) startAgain(req journal.ResetRequest) error {
	begun, err := m.st.Begin(bg, journal.BeginRequest{Run: m.id, Operator: true, Now: m.st.Clock.Now()})
	if err != nil {
		return err
	}
	req.Now, req.Inline = m.st.Clock.Now(), true
	_, err = m.st.Reset(bg, m.id, begun.Lease, req)
	return err
}

// branchUndo is the charge of a branch, as undo gives it back.
type branchUndo struct {
	id string
	m  *branchLife
}

func (u branchUndo) Name() string                              { return "charge-" + u.id }
func (branchUndo) CanUndo() bool                               { return true }
func (branchUndo) Run(context.Context, string) (string, error) { return "", errors.ErrUnsupported }
func (u branchUndo) Undo(ctx context.Context, _, number string) error {
	u.m.mu.Lock()
	defer u.m.mu.Unlock()
	u.m.giveBack(callKey(ctx), func(c *branchCharge) bool { return fmt.Sprint(slices.Index(u.m.charges, c)) == number })
	return nil
}

func (m *branchLife) actions() (actions []undo.Action) {
	for _, id := range branchIDs {
		a, ok := undo.Undoable[string, string](branchUndo{id, m})
		if !ok {
			m.Fatal("the charge has no undo")
		}
		actions = append(actions, a)
	}
	return actions
}

// holdReaders asks all who read the history of the run: no two may contradict one another.
func (m *branchLife) holdReaders(actions []undo.Action) {
	isOpen := func(key string) bool {
		return m.lost[key] != "" && !m.heardOf[key] && slices.ContainsFunc(m.charges, func(c *branchCharge) bool { return c.key == key })
	}
	report, err := agree.Readers{Store: m.st, Run: m.id, Actions: actions, Open: isOpen}.Contradict(bg)
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, c := range report.Found {
		m.lie(c.Kind, "%s", c.How)
	}
	for _, who := range report.Asked {
		m.count[who]++
	}
}

// settle undoes the run: each charge that stands is back once, or a person is told of it.
func (m *branchLife) settle() {
	actions := m.actions()
	if m.holdReaders(actions); m.fault != "" {
		return
	}
	res, err := undo.Run(bg, m.st, m.id, actions)
	var asks []string
	var left *undo.NotCoveredError
	if errors.As(err, &left) {
		asks = left.Keys
		for _, name := range asks {
			if id := pathOf(name); !m.isUnclear(id) {
				m.lie("undo asks a person about a branch where all is clear", "%s: %v", name, left)
			}
		}
		res, err = undo.Run(bg, m.st, m.id, actions, undo.Skip(asks...))
	}
	m.say("undo at the end: %v, a person is asked about %v, %v", res.Undone, asks, err)
	if err != nil {
		m.lie("undo does not go through", "%v", err)
		return
	}
	m.count["undone at the end"]++
	for i, c := range m.charges {
		if c.back == 0 && !slices.ContainsFunc(asks, func(name string) bool { return pathOf(name) == c.id }) {
			m.lie("undo is through, and the charge of a branch stands that it does not name", "charge %d of %s; it asks about %v", i, c.id, asks)
		}
	}
}
