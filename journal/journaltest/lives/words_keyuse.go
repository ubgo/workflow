package lives

import (
	"context"
	"errors"
	"slices"

	"github.com/ubgo/workflow"
)

// stepKeyUse is a Do whose action says that it sends its key, and does not read it in every try.
const stepKeyUse = "key-not-always-read"

// keyTry is what one try of such an action does. One that acts without reading the key sends
// the number of the order, which the bank dedupes by just as well: that is why the action may
// call itself keyed.
type keyTry struct {
	reads bool // it reads its key
	says  int  // what the bank says; refusesItself and failsItself: nobody asked the bank
}

const (
	refusesItself = -1 // the action says a definite no of its own: it is sold out
	failsItself   = -2 // it fails before it sent anything, and nobody but it knows that
)

// goesOn reports whether another try comes after it.
func (t keyTry) goesOn() bool {
	return t.says == madeUnheard || t.says == neverMade || t.says == failsItself
}

// keyPlan is one attempt: its tries. An action sends its key or the number of the order, and the
// same of the two for as long as the run lives, or it would break its own word.
type keyPlan []keyTry

// keyPlans are all plans of an attempt with up to two tries.
func keyPlans(byNumber bool) (out []keyPlan) {
	tries := []keyTry{{true, answers}, {true, declines}, {true, madeUnheard}, {true, neverMade}, {false, refusesItself}, {false, failsItself}}
	if byNumber {
		tries = []keyTry{{true, answers}, {true, declines}, {true, madeUnheard}, {false, answers}, {false, declines}, {false, madeUnheard}}
	}
	for _, first := range tries {
		if !first.goesOn() {
			out = append(out, keyPlan{first})
			continue
		}
		for _, second := range tries {
			out = append(out, keyPlan{first, second})
		}
	}
	return out
}

// keyUse is what the seed names for the one call of such a life.
type keyUse struct {
	byNumber bool
	plans    []keyPlan       // all there are
	tries    map[int]keyPlan // by attempt: the tries still to come
}

// useKey makes the order one call, whose first two attempts are a pair of all plans, given
// back or not. The seeds go through all of them.
func (m *wordLife) useKey(seed int64) {
	byKey, byNumber := keyPlans(false), keyPlans(true)
	n := int64(len(byKey) * len(byKey))
	all := n + int64(len(byNumber)*len(byNumber))
	at := seed % all
	u := &keyUse{plans: byKey, tries: map[int]keyPlan{}}
	if at >= n {
		u.byNumber, u.plans, at = true, byNumber, at-n
	}
	k := int64(len(u.plans))
	u.tries[1], u.tries[2] = slices.Clone(u.plans[at%k]), slices.Clone(u.plans[at/k])
	m.isScripted, m.keyUse, m.next = true, u, map[int]int{}
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	if first := u.tries[1]; first[len(first)-1].says == answers { // the first attempt has to fail, or there is no second
		b.next = nil
	}
	s := &b.steps[0]
	s.goesOn, s.retry, s.back, s.backBy, s.backOnce = false, true, seed/all%2 == 1, "", false
}

// nextTry is what the try that begins now does.
func (u *keyUse) nextTry(m *wordLife, at place) keyTry {
	if at.gen > 1 {
		return u.plans[m.r.Intn(len(u.plans))][0]
	}
	attempt := at.attempt
	if _, ok := u.tries[attempt]; !ok {
		u.tries[attempt] = slices.Clone(u.plans[m.r.Intn(len(u.plans))])
	}
	if len(u.tries[attempt]) == 0 { // a process died, and the call has a try more
		return u.plans[m.r.Intn(len(u.plans))][0]
	}
	t := u.tries[attempt][0]
	u.tries[attempt] = u.tries[attempt][1:]
	return t
}

// keyUnread is why nobody but the action knows that a try did nothing.
const keyUnread = "a try that failed and did not read its key"

// keyUseAct is the action of the step.
func (m *wordLife) keyUseAct(at place, s wordStep) workflow.Action[string, string] {
	path := at.at(s.id)
	return bankAct{name: s.what, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
		t := m.keyUse.nextTry(m, at)
		c := charge{path: path, run: at.run, what: s.what, desk: s.id, gen: at.gen, try: at.attempt}
		if t.reads {
			c.key = callKey(ctx)
		} else {
			m.count["a try did not read its key"]++
		}
		if m.keyUse.byNumber {
			c.key = "order " + s.id
		}
		m.last = path
		switch t.says {
		case refusesItself:
			m.say("  %s %s: refuses itself, and did not read its key", s.what, path)
			if len(m.current(path)) > 0 {
				m.count["an action refused itself, and the charge of an older try stands"]++
			}
			return "", errNo
		case failsItself:
			m.say("  %s %s: fails before it sent anything", s.what, path)
			m.doubt(path, keyUnread)
			return "", errors.New("the settings did not load")
		}
		if at.gen == 1 {
			m.next[at.attempt] = t.says
		}
		id, err := m.ask(c)
		if t.reads && (err == nil || errors.Is(err, errNo)) && m.doubts[path].why == keyUnread {
			delete(m.doubts, path) // the answer under the key settles it
		}
		for _, o := range m.charges { // under the number a new key asks for no other charge
			o.replaced = o.replaced && !(m.keyUse.byNumber && o.path == path)
		}
		return id, err
	}}}
}
