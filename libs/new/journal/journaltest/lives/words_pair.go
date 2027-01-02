package lives

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/ubgo/workflow"
)

// What the bank says to a request, as the numbers that ask draws.
const (
	answers      = 0
	madeUnheard  = 70
	neverMade    = 80
	declines     = 90
	kindsOfDraws = 10 // three names, with a key or without one; and two promises to move nothing, the same
)

// facts is what an attempt has behind its call, and what it hears.
type facts struct {
	drawn
	hears int
}

// allFacts are all that there are of one attempt.
func allFacts() (out []facts) {
	for i := range kindsOfDraws {
		d := drawn{keyed: i%2 == 0}
		said := []int{answers, madeUnheard, neverMade, declines}
		switch i / 2 {
		case 1:
			d.name = newAction
		case 2:
			d.name = movedAction
		case 3, 4: // a look is answered or declined
			d.promise = []string{promiseReads, promiseNothing}[i/2-3]
			said = []int{answers, declines}
		}
		for _, x := range said {
			out = append(out, facts{d, x})
		}
	}
	return out
}

const pairedNewKey = "the second attempt got a new key"

// pair makes the order one call, whose first two attempts are the pair that the seed names of
// all that there are: chance alone comes by some of them once in many thousand lives. Each
// pair comes twice, once with the call given back.
func (m *wordLife) pair(seed int64) {
	all := allFacts()
	n := int64(len(all))
	seed = spread(seed, 2*n*n)
	first, second := all[seed%n], all[seed/n%n]
	m.isScripted = true
	m.behind = map[int]drawn{1: first.drawn, 2: second.drawn}
	m.next = map[int]int{1: first.hears, 2: second.hears}
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	b.steps[0].goesOn, b.steps[0].retry, b.steps[0].back = false, false, seed/(n*n)%2 == 1
	if first.hears == answers { // the first attempt has to fail, or there is no second
		b.failsUntil(2)
	}
}

// flight is what the refund of an attempt is before a release and after it, which comes while
// the refund is at work. A refund that is a look first is a stub that the team ships before the
// real one.
type flight struct {
	before, after string // promiseReads, promiseNothing, or "": it gives the money back
	linked        bool   // the old release has it on Compensating; the new one always has
	isOut         bool   // the new release runs
}

func (m *wordLife) flightOf(at place, s wordStep) *flight {
	call := s.id + "-back"
	id := drawID(at, call, m.madeIn(at, call))
	if f, ok := m.flights[id]; ok {
		return f
	}
	look := pick(m.r, promiseReads, promiseNothing)
	f := &flight{before: look, linked: m.process == nil || m.r.Intn(2) == 0} // within one process the link cannot change
	switch m.r.Intn(4) {
	case 0:
		f.before, f.linked = "", true
	case 1:
		f.before, f.after, f.linked = "", look, true
	}
	m.flights[id] = f
	return f
}

// refundInFlight gives back what the call did, with an action that a release changes after its
// first try: the process of the old release ends then, or the next try is that of the new one.
func (m *wordLife) refundInFlight(ctx workflow.Ctx, at place, s wordStep, call workflow.CallRef, of func() []*charge) error {
	f, path := m.flightOf(at, s), at.at(s.id)
	m.atWork = f
	if f.linked || f.isOut && f.after == "" {
		ctx = workflow.Compensating(ctx, call)
	}
	act := func() workflow.Action[string, string] {
		promise := f.before
		if f.isOut {
			promise = f.after
		}
		return bankAct{name: "refund", promise: promise, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
			key := s.id + " " + callKey(ctx)
			isLast := f.isOut
			f.isOut = true
			var id string
			err := error(nil)
			if promise == "" {
				id, err = m.giveBack(key, path, of)
			} else {
				m.say("  refund of %s: a look, which %s", path, promise)
			}
			if isLast || f.before == f.after {
				return id, err
			}
			m.count["a release came while a refund was at work"]++
			m.doubt(path, "a refund that changed at work")
			m.say("  a release comes: linked %v, it %q and then %q", f.linked, f.before, f.after)
			if m.process != nil {
				m.process.kill()
				return id, err
			}
			return "", errors.Join(errLost, err)
		}}}
	}
	_, err := workflow.Do(ctx, s.id+"-back", act(), "", workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Nanosecond}))
	return err
}

// takeBack brings the old release back when the run says that the new one does not fit it, as
// the docs say: a refund at work may get no other link, and may not become a look. It reports
// whether there was one.
func (m *wordLife) takeBack() bool {
	f := m.atWork
	if f == nil || !f.isOut || f.before == f.after || f.linked && f.before != "" {
		return false
	}
	f.isOut, f.after = false, f.before
	m.count["a release was taken back"]++
	m.say("the run does not fit the new release, and the old one comes back")
	return true
}

// isReleased reports whether the body has a refund that a release changes at work.
func (b *wordBody) isReleased() bool {
	return b != nil && (b.next.isReleased() || slices.ContainsFunc(b.steps, func(s wordStep) bool { return s.what == stepReleased }))
}
