package lives

import (
	"errors"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// refundAgain is what the seed names of a refund that failed and that an operator starts again.
type refundAgain struct {
	keyed  bool
	later  bool // the first attempt gives nothing back: the refund is that of the second, for a charge of the first
	said   int  // what the bank said to the refund that failed
	newKey bool // the operator asks for a new key for it too
	isOver bool // the operator did it
	isHeld bool // and what came of it was held
}

// The stories of these lives.
const (
	refundDone    = "a refund that was started again is done"
	refundNoAgain = "a refund that was started again was refused once more"
	refundNoKey   = "a refund without a key that may have been made was not started again"
	refundNewKey  = "a refund that was refused got a new key by hand"
)

var againStories = []string{refundDone, refundNoAgain, refundNoKey, refundNewKey}

// refundTwoTimes makes the order one charge that is given back. The refund fails, and the reset
// begins at it, so the charge stays as it is. The seed names who makes the charge and the
// refund, whether that has a key, what each hears, and in which attempt the refund is. That
// makes 1728 orders.
func (m *wordLife) refundTwoTimes(seed int64) {
	const orders = 2 * 2 * 2 * 3 * 3 * 2 * 2 * 3 * 2
	draw := seedDraw(spread(seed, orders))
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	s := &b.steps[0]
	*s = wordStep{id: s.id, what: stepKeyed, back: true}
	if draw(2) == 1 {
		s.what = stepChild
		s.kid = &wordBody{name: "flow-" + s.id, end: "done", steps: []wordStep{{id: "pay", what: stepKeyed}}}
	}
	if draw(2) == 1 {
		s.backBy = "child"
	}
	a := &refundAgain{keyed: draw(2) == 0}
	m.next = map[int]int{1: []int{answers, madeUnheard, declines}[draw(3)]}
	a.said = []int{refundRefused, refundUnheard, refundNotMade}[draw(3)]
	a.later, a.newKey = draw(2) == 1, draw(2) == 1
	m.refundsSay = []int{a.said, []int{answers, refundRefused, refundUnheard}[draw(3)]}
	m.next[2] = []int{answers, madeUnheard}[draw(2)]
	m.isScripted, m.again, m.named = true, a, 2
	if a.later {
		m.named = 3
	}
	// The first attempt has to fail, or there is no second. In every other life of the rest the
	// order goes on as another generation once the refund is made.
	switch {
	case (seed+seed/orders)%2 == 0:
		b.next = nil
	case a.later && m.next[1] == answers:
		b.failsUntil(2)
	}
}

// waits reports whether the call is given back by a later attempt alone.
func (a *refundAgain) waits(m *wordLife, at place, s wordStep) bool {
	return a != nil && a.later && at.path == "" && at.gen == 1 && m.madeIn(at, s.id) == 1
}

// request is the reset that begins at the refund, once there is one that failed.
func (a *refundAgain) request(m *wordLife, v journal.View) (journal.ResetRequest, bool) {
	back := m.top.steps[0].id + "-back#0"
	failed := slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == back && r.Status == journal.StatusFailed })
	if a.isOver || v.Generation > 1 || !failed {
		return journal.ResetRequest{}, false
	}
	a.isOver = true
	req := journal.ResetRequest{From: back}
	if a.newKey {
		req.NextKey = []string{back}
	}
	return req, true
}

// isNow reports, once, that the reset at hand is that one.
func (a *refundAgain) isNow() bool {
	now := a.isOver && !a.isHeld
	a.isHeld = a.isOver
	return now
}

// hold holds that reset, and returns what holds the attempt after it. A process that dies makes
// the refund ask again, so nobody can say which answer of the bank it ended on.
func (a *refundAgain) hold(m *wordLife, req journal.ResetRequest, err error) (after func()) {
	mayBeMade := a.said != refundRefused
	switch died := m.count["a process died"] > 0; {
	case err != nil && !errors.Is(err, workflow.ErrMisuse):
		m.lie("a refused reset of a refund is not a misuse", "%v", err)
	case died:
	case mayBeMade && !a.keyed && err == nil:
		m.lie("a refund without a key that may have been made is started again", "from %s", req.From)
	case mayBeMade && !a.keyed:
		m.count[refundNoKey]++
	case mayBeMade && a.newKey && err == nil:
		m.lie("a refund that may have been made gets a new key", "from %s", req.From)
	case !mayBeMade && err != nil:
		m.lie("a refund that was refused is not started again", "%v", err)
	case !mayBeMade && a.newKey:
		m.count[refundNewKey]++
	}
	if err != nil {
		return nil
	}
	charges, attempt := len(m.charges), m.view().Attempt
	return func() {
		v := m.view()
		if v.Attempt == attempt { // the process died before the reset was saved
			return
		}
		if len(m.charges) > charges && v.Generation == 1 {
			m.lie("a reset that begins at the refund makes the charge again", "%d charges, and there were %d", len(m.charges), charges)
		}
		for _, r := range v.Records {
			switch {
			case r.Key != req.From:
			case r.Status == journal.StatusDone:
				m.count[refundDone]++
			case r.Definite:
				m.count[refundNoAgain]++
			}
		}
	}
}
