package lives

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// stepOption is a charge of the order, of its own or of a child. The order makes two of them,
// and waits before the second for its price.
const stepOption = "charge-of-two"

// The calls of such an order, in the order in which it makes them.
const (
	firstPay  = "first"
	priceWait = "price"
	secondPay = "second"
)

var callsOfOptions = []string{firstPay, priceWait, secondPay}

// isPrice is the answer to the wait: the price, and how often it was asked for, "10#2".
var isPrice = workflow.NewSignal[string]("price")

// resetOptions is what the seed names of the reset after the first attempt, with all that a
// ResetRequest can ask for, and what the later ones by chance have to be held to.
type resetOptions struct {
	said    map[string][]int // by call: what the bank says to its next requests
	unkeyed bool             // the second charge has no key
	first   *journal.ResetRequest
	other   bool              // the price is another one when it is asked for again
	asked   int               // how often it was
	heard   string            // the last answer that the order went on with
	dropped bool              // a reset since then left that answer behind
	sent    map[string]string // by call: the key that it went out with since the last reset
}

// The stories of these lives.
const (
	keptDone    = "KeepDone kept a done child"
	ranAgain    = "a done child ran again without KeepDone"
	askedAgain  = "a dropped answer was asked for again"
	offered     = "an answer was offered again"
	twoNewKeys  = "a new key for two calls at once"
	allOptions  = "a reset with KeepDone, DropSignals and a new key"
	keyTooEarly = "a new key for a call before the reset point was refused"
)

var optionStories = []string{keptDone, ranAgain, askedAgain, offered, twoNewKeys, allOptions, keyTooEarly}

// resetWithOptions makes the order two charges with a wait between them, whose answer is the
// price of the second. The seed names who makes each charge, what each hears, and the reset: from
// which call, with which options, and which of the two get a new key. There are 6912 orders, more
// than the lives there are, so these meet every pair of facts and not every order.
func (m *wordLife) resetWithOptions(seed int64) {
	const orders = 2 * 3 * 3 * 4 * 3 * 2 * 2 * 4 * 2
	draw := seedDraw(spread(seed, orders))
	o := &resetOptions{said: map[string][]int{}, sent: map[string]string{}}
	b := m.top
	b.job, b.end = false, "no"
	b.steps = []wordStep{{id: firstPay, what: stepOption, goesOn: true}, {id: secondPay, what: stepOption}}
	b.steps[0].byChild = draw(2) == 1
	switch draw(3) {
	case 1:
		b.steps[1].byChild = true
	case 2:
		o.unkeyed = true
	}
	o.said[firstPay] = []int{[]int{answers, madeUnheard, declines}[draw(3)]}
	second := []int{answers, madeUnheard, neverMade, declines}[draw(4)]
	o.said[secondPay] = []int{second}
	o.first = &journal.ResetRequest{From: callsOfOptions[draw(3)] + "#0", KeepDone: draw(2) == 1, DropSignals: draw(2) == 1}
	o.first.NextKey = [][]string{nil, {firstPay + "#0"}, {secondPay + "#0"}, {firstPay + "#0", secondPay + "#0"}}[draw(4)]
	o.other = draw(2) == 1
	m.isScripted, m.options = true, o
	m.prices = &prices{sent: map[string]string{}, open: map[string]map[string]bool{}}
	// The first attempt has to fail, or there is no second. In every other life of the rest the
	// order goes on as another generation once both charges are made.
	switch {
	case (seed+seed/orders)%2 == 0:
		b.next = nil
	case second == answers:
		b.failsUntil(2)
	}
}

// says answers the wait for the price.
func (o *resetOptions) says() []byte {
	price := firstPrice
	if o.asked++; o.other && o.asked%2 == 0 {
		price = otherPrice
	}
	return fmt.Appendf(nil, "%q", fmt.Sprintf("%s#%d", price, o.asked))
}

// hears holds the answer that the order goes on with: the one from before, until a reset leaves
// it behind.
func (o *resetOptions) hears(m *wordLife, answer string) {
	switch {
	case o.heard == "" || answer == o.heard && !o.dropped:
	case answer == o.heard:
		m.lie("DropSignals drops an answer, and the wait takes it again", "%s", answer)
	case !o.dropped:
		m.lie("a reset without DropSignals loses an answer", "%s was heard before, and now %s", o.heard, answer)
	default:
		m.count[askedAgain]++
	}
	o.heard, o.dropped = answer, false
}

// optionCall makes one of the two charges.
func (m *wordLife) optionCall(ctx workflow.Ctx, at place, s wordStep) (string, error) {
	price := firstPrice
	if s.id == secondPay {
		answer, err := workflow.Wait(ctx, priceWait, isPrice)
		if err != nil {
			return "", err
		}
		m.options.hears(m, answer)
		price, _, _ = strings.Cut(answer, "#")
	}
	keyed := !m.options.unkeyed || s.id == firstPay
	charging := func(at place, id string) bankAct {
		return bankAct{name: s.what, provider: provider{keyed, func(ctx context.Context, price string) (string, error) {
			return m.askOption(ctx, s.id, charge{path: at.at(id), run: at.run, what: s.what, desk: s.id + " at " + price, gen: at.gen, try: at.attempt}, keyed, price)
		}}}
	}
	if !s.byChild {
		return workflow.Do(ctx, s.id, charging(at, s.id), price)
	}
	pay := workflow.Define("pay-"+s.id, func(ctx workflow.Ctx, price string) (string, error) {
		return workflow.Do(ctx, "charge", charging(m.whereIsChild(ctx, at.at(s.id)), "charge"), price)
	})
	return workflow.Call(ctx, s.id, pay, price)
}

// askOption is the request of one of the two charges.
func (m *wordLife) askOption(ctx context.Context, call string, c charge, keyed bool, price string) (string, error) {
	if said := m.options.said[call]; len(said) > 0 {
		m.options.said[call] = said[1:]
		m.next = map[int]int{c.try: said[0]}
		defer func() { m.next = nil }()
	}
	if !keyed {
		return m.ask(c)
	}
	c.key = callKey(ctx)
	m.options.sent[call] = c.key
	return m.askAt(c, price)
}

// request is the reset that the operator asks for: the one that the seed names, and by chance
// after it.
func (o *resetOptions) request(m *wordLife, v journal.View) (journal.ResetRequest, bool) {
	has := func(id string) bool {
		return slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == id+"#0" })
	}
	if v.Generation > 1 || !has(firstPay) || !has(priceWait) || !has(secondPay) {
		return journal.ResetRequest{}, false
	}
	if req := o.first; req != nil {
		o.first = nil
		return *req, true
	}
	from := m.r.Intn(len(callsOfOptions))
	req := journal.ResetRequest{From: callsOfOptions[from] + "#0", KeepDone: m.r.Intn(2) == 0, DropSignals: m.r.Intn(2) == 0}
	for _, id := range callsOfOptions[from:] {
		if id != priceWait && m.r.Intn(3) == 0 {
			req.NextKey = append(req.NextKey, id+"#0")
		}
	}
	return req, true
}

// isAgain reports whether the reset makes the call again.
func isAgain(req journal.ResetRequest, call string) bool {
	return slices.Index(callsOfOptions, pathOf(call)) >= slices.Index(callsOfOptions, pathOf(req.From))
}

// holdOptions holds the plan of a reset to its options, and returns what holds the attempt after it.
func (m *wordLife) holdOptions(v journal.View, req journal.ResetRequest, plan journal.ResetPlan, err error) (after func()) {
	o := m.options
	tooEarly := slices.ContainsFunc(req.NextKey, func(key string) bool { return !isAgain(req, key) })
	switch {
	case tooEarly && err == nil:
		m.lie("a reset takes a new key for a call that it does not make again", "from %s, new key %v", req.From, req.NextKey)
	case tooEarly && !errors.Is(err, workflow.ErrMisuse):
		m.lie("a new key for a call before the reset point is not refused as a misuse", "%v", err)
	case tooEarly:
		m.count[keyTooEarly]++
	}
	if err != nil {
		return nil
	}
	says := strings.Join(slices.Concat(plan.Notes, plan.Unknown), "\n")
	for _, key := range req.NextKey {
		for _, c := range m.standing(pathOf(key)) {
			if !c.replaced && !strings.Contains(says, key) && !saysNewKey(plan, key) {
				m.lie("the plan of a new key does not say that what the old one did stands", "%s; it says %q", key, says)
			}
		}
	}
	if len(req.NextKey) > 1 {
		m.count[twoNewKeys]++
	}
	if req.KeepDone && req.DropSignals && len(req.NextKey) > 0 {
		m.count[allOptions]++
	}
	done := map[workflow.RunID]journal.View{}
	for _, l := range v.Children {
		if c, err := m.read(l.Run); err == nil && c.Status == journal.RunDone && !slices.Contains(req.NextKey, l.Record) {
			done[l.Run] = c
		}
	}
	before := maps.Clone(o.sent)
	clear(o.sent)
	if isAgain(req, priceWait) {
		if req.DropSignals {
			o.dropped = true
		} else {
			m.count[offered]++
		}
	}
	return func() { m.holdAttempt(v, req, done, before) }
}

// saysNewKey reports whether the plan shows a call that did something, or may have, and that it
// is made again under a new key.
func saysNewKey(plan journal.ResetPlan, key string) bool {
	return slices.ContainsFunc(plan.Again, func(p journal.PlannedCall) bool {
		return p.Key == key && p.RaisesKey && (p.Status == journal.StatusDone || p.Unknown)
	})
}

// holdAttempt holds the attempt after a reset: which of the done children ran again, and what
// went out under a new key.
func (m *wordLife) holdAttempt(v journal.View, req journal.ResetRequest, done map[workflow.RunID]journal.View, before map[string]string) {
	now := m.view()
	if now.Attempt == v.Attempt { // the process died before the reset was saved
		return
	}
	for _, l := range v.Children {
		was, isDone := done[l.Run]
		if !isDone {
			continue
		}
		c, err := m.read(l.Run)
		if m.pruned && errors.Is(err, workflow.ErrNotFound) { // the order went on as another generation, and this one was pruned
			continue
		}
		if err != nil {
			m.Fatal(err, m.log)
		}
		isCalled := slices.ContainsFunc(now.Children, func(x journal.ChildLink) bool { return x.Run == l.Run })
		switch ran := c.Attempt > was.Attempt; {
		case ran && !isAgain(req, l.Record):
			m.lie("a done child before the reset point ran again", "%s", l.Record)
		case ran && req.KeepDone:
			m.lie("KeepDone does not keep a done child", "%s", l.Record)
		case ran:
			m.count[ranAgain]++
		case isAgain(req, l.Record) && isCalled && req.KeepDone:
			m.count[keptDone]++
		case isAgain(req, l.Record) && isCalled:
			m.lie("a done child does not run again, and nobody asked to keep it", "%s", l.Record)
		}
	}
	for _, key := range req.NextKey {
		if id := pathOf(key); before[id] != "" && before[id] == m.options.sent[id] {
			m.lie("a call that got a new key goes out with the old one", "%s: %s", key, before[id])
		}
	}
}
