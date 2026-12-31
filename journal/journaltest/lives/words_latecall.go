package lives

import (
	"errors"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

const stepLateCall = "child-too-late" // a Call of a child whose time is over before some attempt makes it

// lateCall is what the seed names of an order whose one call comes too late in its second
// attempt: that attempt starts no child, and says nothing of what the first one did.
type lateCall struct {
	twice  bool // the third attempt comes too late as well
	newKey bool // the operator asks for a new key after a late attempt
}

// lateCalls are all orders that callTooLate makes.
const lateCalls = 288

// callTooLate makes the order one call of a child that charges once. The seeds go through each
// kind of charge, what the child hears, how it ends, and what the operator does.
// Those after them go on as further generations now and then.
func (m *wordLife) callTooLate(seed int64) {
	n := int(spread(seed, lateCalls))
	draw := func(of int) int {
		x := n % of
		n /= of
		return x
	}
	pay := wordStep{id: "pay", what: []string{stepRun, stepUnkeyed, stepKeyed}[draw(3)]}
	m.next = map[int]int{1: []int{answers, madeUnheard, neverMade, declines}[draw(4)]}
	kid := &wordBody{end: []string{"no", "later", "done"}[draw(3)], steps: []wordStep{pay}}
	m.lateCall = &lateCall{newKey: draw(2) == 1, twice: draw(2) == 1}
	id := m.top.steps[0].id
	kid.name = "flow-" + id
	m.top.steps = []wordStep{{id: id, what: stepLateCall, kid: kid, back: draw(2) == 1}}
	m.top.job, m.top.end = false, "no"
	if seed < lateCalls || kid.end != "done" {
		m.top.next = nil
	}
	for b := m.top.next; b != nil; b = b.next { // only the first generation has a child
		for i := range b.steps {
			b.steps[i].what = stepKeyed
		}
	}
	m.isScripted, m.named = true, 3
}

// timeOfCall is the option of a call that this attempt makes too late.
func (m *wordLife) timeOfCall(at place) (opts []workflow.ChildOption) {
	if at.attempt == 2 || at.attempt == 3 && m.lateCall.twice {
		m.count["a child was called too late"]++
		opts = append(opts, workflow.Timeout(-1))
	}
	return opts
}

// asksNewKey reports whether the operator wants a new key for the call, which only an attempt
// before the last one made.
func (m *wordLife) asksNewKey(v journal.View, call string) bool {
	return m.lateCall != nil && m.lateCall.newKey && v.Attempt > 1 &&
		slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == call && r.Request == "" })
}

// holdNewKey holds the answer to that: the call was made, so it has a key to be replaced. Only
// what refuses the reset without a new key too, as a refund that is done, may refuse this one.
func (m *wordLife) holdNewKey(v journal.View, call string, err error) {
	if _, plain := journal.PlanReset(v, journal.ResetRequest{From: call}, m.read); plain != nil {
		return
	}
	m.count["a new key for a call that came too late"]++
	if errors.Is(err, workflow.ErrMisuse) {
		m.lie("the plan refuses a new key for a call that an earlier attempt made", "%s: %v", call, err)
	}
}

// saysAgain reports whether the plan says of the charge that it is made again. That it stands,
// and that the call goes on with its child, sounds like the opposite.
func (l *lateCall) saysAgain(plan journal.ResetPlan, call string) bool {
	return slices.ContainsFunc(slices.Concat(plan.Notes, plan.Unknown, plan.Raises), func(line string) bool {
		return strings.Contains(line, call+"#0") && strings.Contains(line, "again")
	})
}
