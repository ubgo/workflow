package lives

import (
	"errors"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What an operator does with the order once it failed.
const (
	opResume = "resume"
	opMove   = "move" // to version 2 of the flow, whose body makes one charge more
	opReset  = "reset"
	opUndo   = "undo"
	opCancel = "cancel"
	opRefund = "undo and reset of the refund alone" // in the group of who gives back
)

// moreStep is the charge that only version 2 makes.
const moreStep = "more"

var allOps = []string{opResume, opMove, opReset, opUndo, opCancel}

// operated is what the seed names for a life with an operator.
type operated struct {
	ops  []string // still to come
	more int      // what the bank says to the charge of version 2
}

// operate makes the order one call, with a key or without, given back or not, whatever it
// hears, and names two things that an operator does after it, one after the other. The seeds
// go through all of them.
func (m *wordLife) operate(seed int64) {
	n := int(spread(seed, 1200))
	draw := func(of int) int {
		x := n % of
		n /= of
		return x
	}
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	if m.r.Intn(8) > 0 { // in the others the operator comes in the second generation
		b.failsUntil(2)
	} else if b.next != nil {
		b.next.end = "no"
	}
	s := &b.steps[0]
	first, second := allOps[draw(len(allOps))], allOps[draw(len(allOps))]
	hears := []int{answers, madeUnheard, neverMade, declines}[draw(4)]
	s.what = []string{stepKeyed, stepUnkeyed}[draw(2)]
	s.back, s.backBy, s.backOnce = draw(2) == 1, "", false
	more := []int{answers, madeUnheard, declines}[draw(3)]
	s.goesOn, s.retry = true, false // version 2 has a step after it
	m.isScripted = true
	m.operated, m.next = &operated{[]string{first, second}, more}, map[int]int{1: hears}
}

// operates does the next thing that the operator does. It reports whether there was one.
func (m *wordLife) operates() bool {
	if m.operated == nil || len(m.operated.ops) == 0 {
		return false
	}
	op := m.operated.ops[0]
	m.operated.ops = m.operated.ops[1:]
	m.count["an operator: "+op]++
	m.say("an operator: %s", op)
	switch op {
	case opReset:
		m.reset()
	case opUndo:
		m.undoInBetween()
	case opCancel:
		m.cancel()
	case opRefund:
		m.refundsAlone()
	case opMove:
		m.moveOn()
		m.resume()
	case opResume:
		m.resume()
	}
	return true
}

// resume lets the order go on over all that it saved: what it did is not done again.
func (m *wordLife) resume() {
	if m.isUndoneNow() {
		m.holdRefused("a resume")
		return
	}
	before := len(m.charges)
	attempt, moved := m.view().Attempt, m.top.version == 2 && !m.hasCall(moreStep)
	m.changed = "a resume"
	m.holdError(m.play())
	if v := m.view(); v.Attempt != attempt {
		m.lie("a resume began an attempt", "%d, and it was %d", v.Attempt, attempt)
	}
	for _, c := range m.charges[before:] {
		isFirst := !slices.ContainsFunc(m.charges[:before], func(o *charge) bool { return o.path == c.path })
		if m.codecs.mayStop() && isFirst { // the order had not come there, or heard a no there
			continue
		}
		if !moved || c.path != moreStep {
			m.lie("a resume made a "+c.what+" again", "%s", c.path)
		}
	}
}

// moveOn moves the order to version 2, whose body makes one charge more.
func (m *wordLife) moveOn() {
	if m.st.Move == nil || m.top.version == 2 {
		return
	}
	if err := m.st.Move(m.id, 2); err != nil {
		m.Fatal(err, m.log)
	}
	m.count["an order goes on with another version"]++
	if m.operated != nil {
		m.next[m.view().Attempt] = m.operated.more
	}
	m.top.version = 2
	last := m.top
	for last.next != nil {
		last = last.next
	}
	last.steps = append(slices.Clone(last.steps), wordStep{id: moreStep, what: stepKeyed, goesOn: true})
}

func (m *wordLife) hasCall(id string) bool {
	return slices.ContainsFunc(m.view().Records, func(r journal.Record) bool { return pathOf(r.Key) == id })
}

// cancel ends the order for good. It gives nothing back, and nothing goes on with it after
// that but an undo.
func (m *wordLife) cancel() {
	take := func() (journal.Begun, error) {
		return m.st.Begin(bg, journal.BeginRequest{Run: m.id, Operator: true, Now: m.host().Now()})
	}
	begun, err := take()
	if err != nil {
		m.Fatal(err, m.log)
	}
	if _, err := m.st.Settle(bg, begun.Lease, journal.Settlement{Run: m.id, Status: journal.RunCancelled, Now: m.host().Now()}); err != nil {
		m.Fatal(err, m.log)
	}
	m.changed = "a cancel"
	if s := m.view().Status; s != journal.RunCancelled {
		m.lie("a cancelled order is not", "it is %s", s)
	}
	before := len(m.charges)
	from := namesOfCalls(m.view())[0]
	if _, err := journal.PlanReset(m.view(), journal.ResetRequest{From: from}, m.read); !errors.Is(err, journal.ErrRunEnded) {
		m.lie("a cancelled order can be reset, says the plan", "%v", err)
	}
	for _, way := range []struct { // in order: each draws from chance
		what string
		opts []workflow.InlineOption
	}{{"goes on", nil}, {"is reset", []workflow.InlineOption{workflow.ResetFrom(from)}}} {
		if err := m.play(way.opts...); err == nil || len(m.charges) > before {
			m.lie("a cancelled order "+way.what, "%v", err)
		}
	}
}
