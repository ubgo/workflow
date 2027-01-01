package lives

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What a detached child does before somebody starts it again alone.
const (
	looseDeclined = iota // the bank says no, so the child leaves nothing
	looseLeaves          // it pays and then fails, and pays under the same key later
	looseReturns         // it pays and then fails, and gives that back later
	looseWays
	looseRefund = looseWays // it is the refund of a charge of its parent, which the bank refuses first
)

const (
	startedAlone = "a detached child was started again alone"
	paidAlone    = "a detached child that had left nothing paid as it was started again alone"
	backAlone    = "a detached child gave back what it had left as it was started again alone"
	refundAlone  = "a refund by a detached child was refused, and made as the child was started again alone"
	aloneBehind  = "a detached child was started again alone, and then its parent's old generation was pruned"
	aloneCancel  = "a detached child was started again alone after the order was cancelled"
)

var aloneStories = []string{startedAlone, paidAlone, backAlone, refundAlone, aloneBehind, aloneCancel}

// loose is a detached child that fails until it is started again alone.
type loose struct {
	flow     workflow.Flow[string, string]
	path     string
	way      int
	isMended bool // somebody starts it again
	passes   int  // how often its body began
}

// callLoose calls a detached child that charges, or starts one with a Spawn, and goes on however it ends.
func (m *wordLife) callLoose(ctx workflow.Ctx, path string, s wordStep) (string, error) {
	var fl workflow.Flow[string, string]
	fl = workflow.Define("loose-"+s.id, func(ctx workflow.Ctx, _ string) (string, error) {
		at := m.whereIsChild(ctx, path)
		if s.bySpawn {
			at = m.whereIsItem(ctx, path)
		}
		l, ok := m.loose[at.run]
		if !ok {
			l = &loose{flow: fl, path: at.path, way: m.tidies.Intn(looseWays)}
			m.loose[at.run] = l
		}
		l.passes++
		return m.payLoose(ctx, at, s, l)
	})
	if !s.bySpawn {
		_, err := workflow.Call(ctx, s.id, fl, "", workflow.Detach())
		return m.paidByLoose(ctx, s), err
	}
	group, err := workflow.Spawn(ctx, s.id, fl, []string{"x"}, workflow.Detach())
	if err != nil {
		return "", err
	}
	_, err = workflow.Wait(ctx, s.id+"-all", group.Done())
	return m.paidByLoose(ctx, s), err
}

const backOverSpawn = "a refund of a child that ended done over a run of its Spawn that it did not hear as done"

// isBackUnheard reports whether the path, or any for "", is that of a detached run of a Spawn which failed or
// still waits, below a call that was given back, and the run that started it ended done: who gave that call
// back was told of a result, and not of this run, so the library does not say for sure that the refund holds
// for it. The bank knows that it does.
func (m *wordLife) isBackUnheard(path string) bool {
	for id, l := range m.loose {
		if path != "" && l.path != path && !isBelow(path, l.path) {
			continue
		}
		v, err := m.read(id)
		if err != nil || v.Parent == nil || !strings.Contains(l.path, "/") {
			continue
		}
		up, err := m.read(v.Parent.Run)
		if err != nil || up.Status != journal.RunDone || v.Parent.Size == 0 { // no item of a Spawn
			continue
		}
		for back := range m.callsBack {
			if isBelow(l.path, back) {
				return true
			}
		}
	}
	return false
}

// chargeAndRefundLoose charges, and gives that back with a detached child that the bank refuses first.
func (m *wordLife) chargeAndRefundLoose(ctx workflow.Ctx, at place, s wordStep) (string, error) {
	path := at.at(s.id)
	id, err := workflow.Do(ctx, s.id, bankAct{name: stepLooseBack, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
		return m.ask(charge{path: path, run: at.run, what: stepLooseBack, desk: s.id, key: callKey(ctx), gen: at.gen, try: at.attempt})
	}}}, "")
	call, ok := workflow.LastCall(ctx)
	if err != nil || !ok {
		return id, err
	}
	var fl workflow.Flow[string, string]
	fl = workflow.Define("loose-back-"+s.id, func(ctx workflow.Ctx, _ string) (string, error) {
		kid := m.whereIsChild(ctx, path)
		l, ok := m.loose[kid.run]
		if !ok {
			l = &loose{flow: fl, path: path, way: looseRefund}
			m.loose[kid.run] = l
		}
		l.passes++
		return workflow.Do(ctx, looseCall(l), bankAct{name: "refund", provider: provider{true, func(ctx context.Context, _ string) (string, error) {
			if !l.isMended {
				m.say("  refund of %s by a detached child: refused", path)
				m.doubt(path, aRefusedRefund)
				return "", errNo
			}
			return m.giveBack(s.id+" "+callKey(ctx), path, func() []*charge { return m.told(id) })
		}}}, "")
	})
	if _, err := workflow.Call(workflow.Compensating(ctx, call), s.id+"-back", fl, "", workflow.Detach()); err != nil {
		return id, nil // it stands, and the body goes on: the error is that of the refund
	}
	return "", nil
}

// looseCall is the call that such a child starts again from.
func looseCall(l *loose) string {
	if l.way == looseRefund {
		return "refund"
	}
	return "charge"
}

// paidByLoose names what the child of the step did in its last attempt and what stands of it, also
// when it failed: the body asks the bank.
func (m *wordLife) paidByLoose(ctx workflow.Ctx, s wordStep) string {
	v, err := m.read(workflow.Info(ctx).Ref.ID)
	if err != nil {
		m.Fatal(err, m.log)
	}
	var ids []string
	for _, l := range v.Children {
		if pathOf(l.Record) != s.id {
			continue
		}
		for i, c := range m.charges {
			if c.run == l.Run && c.back == 0 {
				ids = append(ids, strconv.Itoa(i))
			}
		}
	}
	return strings.Join(ids, " ")
}

// payLoose is the body of that child.
func (m *wordLife) payLoose(ctx workflow.Ctx, at place, s wordStep, l *loose) (string, error) {
	path := at.at("charge")
	id, err := workflow.Do(ctx, "charge", bankAct{name: stepLoose, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
		if l.way == looseDeclined && !l.isMended {
			m.say("  %s %s: declined", stepLoose, path)
			return "", errNo
		}
		return m.ask(charge{path: path, run: at.run, what: stepLoose, desk: s.id, key: callKey(ctx), gen: at.gen, try: at.attempt})
	}}}, "")
	switch {
	case err != nil:
		return "", err
	case l.way == looseDeclined, l.way == looseLeaves && l.isMended:
		return id, nil
	case !l.isMended:
		return "", workflow.Permanent(errors.New("no courier"))
	}
	call, ok := workflow.LastCall(ctx)
	if !ok {
		return id, nil
	}
	_, err = workflow.Do(workflow.Compensating(ctx, call), "charge-back", bankAct{name: "refund", provider: provider{true, func(ctx context.Context, _ string) (string, error) {
		return m.giveBack(s.id+" "+callKey(ctx), path, func() []*charge { return m.told(id) })
	}}}, "")
	return "", err
}

// startAlone starts each detached child that failed again alone, half of the time: an operator
// repaired what was wrong. It reports whether one went on.
func (m *wordLife) startAlone() (any bool) {
	if !m.alone {
		return false
	}
	runs, err := newWholeStore(m.st).tree(m.id)
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, v := range runs {
		if l := m.loose[v.Run]; l != nil && v.Status == journal.RunFailed && m.tidies.Intn(2) == 0 {
			any = m.startOneAlone(v, l) || any
		}
	}
	return any
}

// seeEnds keeps the error of each failed run of the order as it is before one of them goes on alone, so that the
// check knows what came after which error.
func (m *wordLife) seeEnds() {
	runs, err := newWholeStore(m.st).tree(m.id)
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, v := range runs {
		m.ends.See(v)
	}
}

func (m *wordLife) startOneAlone(v journal.View, l *loose) bool {
	m.seeEnds()
	was, n, passes := l.isMended, len(m.charges), l.passes
	l.isMended = true
	opts := []workflow.InlineOption{workflow.Store(m.st), workflow.Clock(m.host()), workflow.RunIDOf(v.Run)}
	how := "resumed"
	if l.way == looseDeclined || l.way == looseRefund || m.tidies.Intn(3) > 0 { // a no that is saved stays one in a resume
		how, opts = "reset", append(opts, workflow.ResetFrom(looseCall(l)+"#0"))
	}
	m.say("the child %s is %s alone", l.path, how)
	_, err := workflow.RunInline(bg, l.flow, m.inputOf(v), opts...)
	m.say("the child %s ends: %v", l.path, err)
	if l.passes == passes { // the library refused it: the run above still has to do with it
		l.isMended = was
		m.count["a detached child was not let go on alone"]++
		return false
	}
	if m.isLeftBehind(v) { // the order has another child in its place, whose no says nothing of this one
		for _, c := range m.charges {
			c.replaced = c.replaced || c.run == v.Run
		}
	}
	m.unclear, m.changed = true, startedAlone // what its parent heard of it is old
	for back := range m.callsBack {
		if isBelow(l.path, back) {
			m.doubt(l.path, "a child that went on alone after a refund above it")
		}
	}
	m.count[startedAlone]++
	switch of := m.standing(l.path); {
	case len(m.charges) > n && len(of) > 0 && l.way == looseDeclined:
		m.count[paidAlone]++
	case l.way == looseRefund && len(of) == 0:
		m.count[refundAlone]++
	case l.way == looseReturns && len(of) == 0:
		m.count[backAlone]++
	}
	return true
}

// isLeftBehind reports whether an operator replaced the child, or a run above it, by one with a new key.
func (m *wordLife) isLeftBehind(v journal.View) bool {
	for !m.leftBehind[v.Run] {
		if v.Parent == nil {
			return false
		}
		up, err := m.read(v.Parent.Run)
		if errors.Is(err, journal.ErrNotFound) {
			return false
		}
		if err != nil {
			m.Fatal(err, m.log)
		}
		v = up
	}
	return true
}

// goesOnAlone lets such a child go on while the order waits in a later generation, and prunes the
// older one behind it. It reports whether the order has something to do again.
func (m *wordLife) goesOnAlone() bool {
	if !m.alone || !m.isLeftToWait {
		return false
	}
	m.isLeftToWait = false
	went := m.startAlone()
	if m.tidies.Intn(3) > 0 {
		if m.prune(); went && slices.ContainsFunc(m.view().Past, func(s journal.Stretch) bool { return s.Pruned != nil }) {
			m.count[aloneBehind]++
		}
	}
	return true
}

// cancelAndStartAlone ends the order for good, and then such a child goes on.
func (m *wordLife) cancelAndStartAlone() {
	if !m.alone || m.view().Status != journal.RunFailed || m.tidies.Intn(2) == 0 {
		return
	}
	m.cancel()
	m.say("the order is cancelled")
	if m.startAlone() {
		m.count[aloneCancel]++
	}
	m.holdHistory()
}
