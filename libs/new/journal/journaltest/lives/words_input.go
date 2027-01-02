package lives

import (
	"context"
	"errors"
	"strings"

	"github.com/ubgo/workflow"
)

// The prices that a call may be made with. Another price is another input, so it is another
// request, and what an earlier attempt did at the first price stays beside it.
const (
	firstPrice = "10"
	otherPrice = "20"
)

const otherInput = "an input before this one got no answer"

// prices are what a life of them knows besides.
type prices struct {
	of     map[int]string             // by attempt
	asks   bool                       // an earlier call of the order asks for the price; otherwise the code has it
	backAt int                        // the attempt that gives the charge back, 0 for none
	sent   map[string]string          // the price that each key went out with
	open   map[string]map[string]bool // by path: the keys of the requests that got no answer yet
}

const pricedOrders = 2 * 2 * 4 * 4 * 4 * 4 * 2

// pricedAttempts makes the order one call that three attempts make, each with a price and an
// answer. The seed names them: what the first hears, and of the others the price too. So the
// price stays, changes, and comes back, each beside each answer. There are 2048 of them: the
// lives without a death meet nearly all, those with deaths a half.
func (m *wordLife) pricedAttempts(seed int64) {
	said := []int{answers, madeUnheard, neverMade, declines}
	parity := (seed + seed/pricedOrders) % 2
	seed = spread(seed, pricedOrders)
	draw := func(n int) int {
		x := int(seed % int64(n))
		seed /= int64(n)
		return x
	}
	price := func() string { return []string{firstPrice, otherPrice}[draw(2)] }
	m.isScripted, m.named = true, 3
	m.next = map[int]int{1: said[draw(4)], 2: said[draw(4)], 3: said[draw(4)]}
	m.prices = &prices{
		of:     map[int]string{1: firstPrice, 2: price(), 3: price()},
		backAt: draw(4),
		asks:   draw(2) == 1,
		sent:   map[string]string{},
		open:   map[string]map[string]bool{},
	}
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	b.steps[0].goesOn, b.steps[0].retry = parity == 1, false
	if m.prices.backAt == 3 && m.prices.asks { // what the last one gave back is history then
		b.steps[0].goesOn = true
		b.goesOnFrom(3)
	} else if m.next[1] == answers || m.next[2] == answers { // those attempts have to fail, or there is no third
		b.failsUntil(3)
	}
}

// firstCall is where a reset begins that makes the first call of the order again.
func (m *wordLife) firstCall() string {
	id := m.top.steps[0].id
	if m.codecs != nil && m.codecs.isSecond {
		id = m.top.steps[1].id
	}
	if m.prices != nil && m.prices.asks {
		id += "-price"
	}
	return id + "#0"
}

func (m *wordLife) price(attempt int) string {
	p, ok := m.prices.of[attempt]
	if !ok {
		p = pick(m.r, firstPrice, otherPrice)
		m.prices.of[attempt] = p
	}
	return p
}

// pricedCall charges at the price of the attempt.
func (m *wordLife) pricedCall(ctx workflow.Ctx, at place, s wordStep) (string, error) {
	price := m.price(m.madeIn(at, s.id)) // a call that a reset kept keeps its price
	if m.prices.asks {
		var err error
		price, err = workflow.Run(ctx, s.id+"-price", func(context.Context) (string, error) { return m.price(at.attempt), nil }, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
	}
	return workflow.Do(ctx, s.id, bankAct{name: s.what, provider: provider{true, func(ctx context.Context, price string) (string, error) {
		return m.askAt(charge{
			path: at.at(s.id), run: at.run, what: s.what, desk: s.id + " at " + price, gen: at.gen, try: at.attempt, key: callKey(ctx),
		}, price)
	}}}, price)
}

// askAt is a request at a price. The bank keeps the price with the key: one that comes with
// two prices would be answered with the charge of the first.
func (m *wordLife) askAt(c charge, price string) (string, error) {
	if was, ok := m.prices.sent[c.key]; ok && was != price {
		m.lie("one key goes out with two inputs", "%s: %s with %s, and then with %s", c.path, c.key, was, price)
	}
	for _, was := range m.prices.sent {
		if was != price {
			m.count["a call with another input"]++
			break
		}
	}
	m.prices.sent[c.key] = price
	id, err := m.ask(c)
	open := m.prices.open[c.path]
	if open == nil {
		open = map[string]bool{}
		m.prices.open[c.path] = open
	}
	if delete(open, c.key); errors.Is(err, errLost) {
		open[c.key] = true
	}
	// The bank settles one doubt with the answer to one key. So a request that got none and
	// that no later one repeats is a doubt of its own.
	switch d := m.doubts[c.path]; {
	case len(open) == 0 && d.why == otherInput:
		delete(m.doubts, c.path)
	case len(open) > 1 && d.key != "", len(open) == 1 && d.key != "" && !open[d.key]:
		m.doubt(c.path, otherInput)
	}
	return id, err
}

// isPriced reports whether the step is a call with a price, and whether this attempt gives
// back what it did. A refund that a reset kept is still made.
func (m *wordLife) isPriced(at place, s wordStep) (priced, back bool) {
	if !strings.HasPrefix(s.what, stepPriced) || m.mixed != nil { // a mixed order gives it back as any other step
		return false, false
	}
	return true, m.madeIn(at, s.id+"-back") == m.prices.backAt
}
