package lives

import (
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

const stepChildPriced = "child-with-a-price" // a Call of a child that charges the price it is given

// childPrice is a life of an order that calls one child, with a price and an end of its own in
// each attempt. Another price is another input, so it is another child at the same place.
type childPrice struct {
	path string                    // of the call
	at   map[workflow.RunID]string // the price that each child was given
	says map[int]int               // by attempt of the order: what the bank says to the charge
	back map[int]int               // the same for the refund that the child makes itself, noRefund for none
	ends map[int]string            // the same for how the child ends
	now  workflow.RunID            // the child that began last
	keep bool                      // the first reset keeps the child if it is done
}

const noRefund = -1

var childPriceStories = []string{
	"a call with another input", "a child gave its own charge back", "a child with another price, after one that gave all back, is refused",
}

const childPrices = 2 * 4 * 3 * 3 * 4 * 2 * 3

// pricedChildren makes the order one call of a child that is called again after a reset. The
// seed names both prices, what the bank says to both charges, whether each child gives back
// what it did and how that ends, how the first one ends, and whether the order gives back too or
// the reset keeps a child that is done: over one that gave something back no other reset goes.
func (m *wordLife) pricedChildren(seed int64) {
	draw := seedDraw(spread(seed, childPrices))
	said := []int{answers, madeUnheard, neverMade, declines}
	s := &m.top.steps[0]
	c := &childPrice{path: s.id, at: map[workflow.RunID]string{}}
	m.prices = &prices{
		of:   map[int]string{1: firstPrice, 2: []string{otherPrice, firstPrice}[draw(2)]},
		sent: map[string]string{}, open: map[string]map[string]bool{},
	}
	c.says = map[int]int{1: said[draw(4)], 2: said[draw(4)]}
	c.back = map[int]int{1: []int{answers, noRefund, refundRefused}[draw(3)], 2: []int{answers, noRefund}[draw(2)]}
	c.ends = map[int]string{1: []string{"no", "done", "later"}[draw(3)]}
	m.isScripted, m.childPrice = true, c
	s.what, s.backBy, s.backOnce, s.backDone, s.retry = stepChildPriced, "", false, false, false
	more := draw(3)
	s.back, c.keep = more == 1, more == 2
	if c.keep { // there has to be a done child to keep, and another price that it does not have
		c.says[1], c.ends[1], m.prices.of[2] = answers, "done", otherPrice
	}
	s.kid = &wordBody{name: "flow-" + s.id, end: "no", steps: []wordStep{{id: "charge", what: stepKeyed}}}
	m.top.steps, m.top.job, m.top.end = m.top.steps[:1], false, "no"
	if (seed+seed/childPrices)%2 == 0 {
		m.top.next = nil
	}
}

// call is the input of the child and its body, as the attempt that made the call has them.
func (c *childPrice) call(m *wordLife, at place, s wordStep) (string, *wordBody) {
	n := m.madeIn(at, s.id)
	if _, ok := c.ends[n]; !ok {
		c.ends[n] = pick(m.r, "no", "done", "later")
	}
	if _, ok := c.back[n]; !ok {
		c.back[n] = pick(m.r, answers, noRefund)
	}
	kid := *s.kid
	kid.end, kid.steps = c.ends[n], slices.Clone(kid.steps)
	kid.steps[0].back = c.back[n] != noRefund
	return m.price(n), &kid
}

// begins takes the price of the child from its input. What is left of that is its generation.
func (c *childPrice) begins(at place, input string) string {
	if c == nil || at.path != c.path {
		return input
	}
	c.at[at.run], c.now = input, at.run
	return ""
}

// charges is the request of the child, whose answers and those to its refund the seed names.
func (c *childPrice) charges(m *wordLife, ask charge) (string, error) {
	n := m.view().Attempt
	if x, ok := c.says[n]; ok {
		m.next = map[int]int{ask.try: x}
		delete(c.says, n)
	}
	if x := c.back[n]; x != noRefund {
		m.refundSays = &x
	}
	price := c.at[ask.run]
	ask.desk += " at " + price
	id, err := m.askAt(ask, price)
	gaveAllBack := len(m.standing(c.path)) == 0 && slices.ContainsFunc(m.charges, func(o *charge) bool { return o.desk != ask.desk && o.back > 0 })
	if err != nil && workflow.IsPermanent(err) && gaveAllBack {
		m.count["a child with another price, after one that gave all back, is refused"]++
	}
	return id, err
}

// request is the first reset, when it keeps a child that is done.
func (c *childPrice) request(v journal.View) (journal.ResetRequest, bool) {
	keep := c.keep && v.Attempt == 1 && v.Generation == 1
	return journal.ResetRequest{From: c.path + "#0", KeepDone: true}, keep
}

// ofChild leaves those of the charges that the run made itself, or with the run of the order the
// child that it called last: a child with another price is at the same path.
func (c *childPrice) ofChild(run workflow.RunID, path string, all []*charge) []*charge {
	if c == nil || path != c.path && !isBelow(path, c.path) {
		return all
	}
	if path == c.path {
		run = c.now
	}
	return slices.DeleteFunc(all, func(o *charge) bool { return o.run != run })
}

// saysNo notes that the last pass of a run ended with a permanent error, of its own or of one
// of its calls: whoever hears of it hears a permanent one too, unless something is left.
func (m *wordLife) saysNo(path string, err error) error {
	if workflow.IsPermanent(err) {
		m.noOf[path] = true
	}
	return err
}

// isAllClear reports whether nothing at the path or below it stands, and nothing came there
// that the library cannot know the end of. Then no word may be careful.
func (m *wordLife) isAllClear(path string) bool {
	if m.isBlurred || m.pruned || m.tookNewKey || m.count["undone in between"] > 0 || len(m.standing(path)) > 0 || m.whyMaybe(path) != "" {
		return false
	}
	for at := range m.doubts {
		if path == "" || isBelow(at, path) {
			return false
		}
	}
	for at := range m.callsBack { // a refund of a child need not speak for its earlier attempts
		if path == "" || at == path || isBelow(at, path) || strings.HasPrefix(path, at+"/") {
			return false
		}
	}
	return true
}
