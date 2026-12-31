package lives

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// Who gives a charge back.
const (
	backByDo    = "a Do" // when the charge is that of a grandchild, the child between gives it back too
	backByRun   = "a Run"
	backBySpawn = "a child of a Spawn, without a link"
	backByTwo   = "two, one after the other"
	backByChild = "a child"
	backByLate  = "a child that waits first, maybe longer than its call"
)

// What a refund gives back.
const (
	backHalf   = "a half of it, without a link"
	backRest   = "a half without a link, and then the rest"
	backLooked = "nothing, as a person did it before: a child looks and ends done"
	backOnlyDo = "nothing, as a person did it before: a Do looks"
	backLater  = "all of it, after another call"
)

// There is no life with a linked refund that says done and gave back a part, the charge of
// another call, or nothing. workflow.Compensating says: "The link means all of it: one linked
// call that is done speaks for the whole effect", and "a child that could not give back must
// return an error". The library sees no difference between such a refund and one that gave all
// back, so the life would be that of backByDo, and the money that stands is the flow's fault.

var (
	allWhoGiveBack = []string{backByDo, backByRun, backBySpawn, backByTwo, backByChild, backByLate}
	allGivenBack   = []string{backByDo, backHalf, backRest, backLooked, backOnlyDo, backLater}
)

func storiesOf(ways []string) (out []string) {
	for _, way := range ways {
		out = append(out, "given back by "+way)
	}
	return out
}

// The actions of a refund that has no link. The Undo of each does nothing.
const (
	refundByID = "refund-by-id"
	refundHalf = "refund-half"
)

// refunders is what the seed names of a life whose attempts give back each in a way of its own.
type refunders struct {
	ways  []string
	of    map[string]string // by drawID of the charge: the way of the attempt that made it
	now   string            // that of the call that the order makes now
	first string            // the step whose first two attempts the seed names
	held  func() error      // the refund of that step, which waits for the next one
	flows map[workflow.RunID]workflow.Flow[string, string]
}

// What a bank says to the first refund, as the numbers that giveBack draws.
var allRefundAnswers = []int{answers, refundUnheard, refundNotMade, refundRefused}

const refundNotMade = 85

// seedDraw takes the choices of a table out of a seed, one after the other.
func seedDraw(seed int64) func(of int) int {
	n := int(seed)
	return func(of int) int {
		x := n % of
		n /= of
		return x
	}
}

// refundBy makes the order one call that is given back. Every pair of who does it in the first
// two attempts is met by every answer to the first refund, by a charge of the order and one of a
// grandchild, and by what an operator does between the two. That makes 1728 orders.
func (m *wordLife) refundBy(seed int64) {
	draw := seedDraw(spread(seed, 1728))
	b := m.scriptRefunds(allWhoGiveBack, draw)
	isBelow := draw(2) == 1
	ops := [][]string{{opReset}, {opRefund, opReset}, {opUndo, opReset}}[draw(3)]
	m.operated = &operated{ops: slices.Clone(ops)}
	m.next = map[int]int{1: []int{answers, madeUnheard}[draw(2)]}
	if !isBelow {
		return
	}
	// The child calls a grandchild that pays, and says no after it or not.
	pays := &wordBody{name: "flow-below", steps: []wordStep{{id: "charge", what: stepRefunds}}, end: "done"}
	calls := &wordBody{name: "flow-between", steps: []wordStep{{id: "below", what: stepChild, kid: pays}}, end: pick(m.r, "done", "no")}
	b.steps[0].what, b.steps[0].kid = stepChild, calls
}

// refundOf makes the order two calls that are given back, the first in one way or another. Every
// pair of them in the first two attempts is met by every answer to the first refund, and by
// what an operator does between the two. That makes 576 orders.
func (m *wordLife) refundOf(seed int64) {
	draw := seedDraw(spread(seed, 576))
	b := m.scriptRefunds(allGivenBack, draw)
	m.operated = &operated{ops: slices.Clone([][]string{{opReset}, {opUndo, opReset}}[draw(2)])}
	m.next = map[int]int{1: []int{answers, madeUnheard}[draw(2)]}
	second := b.steps[0]
	second.id += "-next"
	b.steps = append(b.steps, second)
}

// scriptRefunds is what both have: one step, two ways, and the answer to the first refund.
func (m *wordLife) scriptRefunds(ways []string, draw func(int) int) *wordBody {
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	if m.r.Intn(8) > 0 { // in the others the attempts come in the second generation, with ways of their own
		b.next = nil
	} else if b.next != nil {
		b.next.end = "no"
	}
	s := &b.steps[0]
	s.what, s.kid, s.back, s.retry, s.goesOn = stepRefunds, nil, true, false, true
	m.isScripted = true
	m.refunders = &refunders{ways: ways, of: map[string]string{}, first: s.id, flows: map[workflow.RunID]workflow.Flow[string, string]{}}
	for attempt := 1; attempt <= 2; attempt++ {
		m.refunders.of[drawID(place{run: m.id}, s.id, attempt)] = ways[draw(len(ways))]
	}
	says := allRefundAnswers[draw(len(allRefundAnswers))]
	m.refundSays = &says
	return b
}

// setWay finds how the step of the order is given back: as the attempt has it that made its
// call. What is below the order has no way of its own.
func (m *wordLife) setWay(at place, s wordStep) {
	if m.refunders == nil || at.path != "" {
		return
	}
	if s.id == m.refunders.first || at.gen > 1 { // what a pass that died has left holds the Ctx of that pass
		m.refunders.held = nil
	}
	id := drawID(at, s.id, m.madeIn(at, s.id))
	if at.gen > 1 {
		id += " later generation"
	}
	way, ok := m.refunders.of[id]
	switch {
	case ok:
	case at.gen == 1 && s.id != m.refunders.first:
		way = backByDo
	default:
		way = pick(m.r, m.refunders.ways...)
		if at.gen > 1 && way == backLater { // no other call need come after it
			way = backByDo
		}
	}
	m.refunders.of[id], m.refunders.now = way, way
}

// dropHeld counts a refund that waited for another call when the order ended without it. The
// charge stands then, and holdError and holdHistory ask the order, Standings and undo for it.
func (m *wordLife) dropHeld() {
	if m.refunders == nil || m.refunders.held == nil {
		return
	}
	m.refunders.held = nil
	m.count["a refund waited for a call that never came"]++
	m.say("the refund that waited is never made")
}

// isGivenBack reports whether the step is given back by the body that makes it.
func (m *wordLife) isGivenBack(at place, s wordStep) bool {
	if m.refunders == nil || at.path == "" {
		return s.back
	}
	return s.isCall() && m.refunders.now == backByDo
}

// refundAs gives a call of the order back in the way that the attempt has.
func (m *wordLife) refundAs(ctx workflow.Ctx, at place, s wordStep, call workflow.CallRef, of func() []*charge) error {
	way, id := m.refunders.now, s.id+"-back"
	linked := workflow.Compensating(ctx, call)
	m.count["given back by "+way]++
	m.say("  %s is given back by %s", s.id, way)
	var err error
	switch way {
	case backByRun:
		_, err = workflow.Run(linked, id, func(context.Context) (string, error) { return m.refundWithoutKey(at, s, of) })
	case backBySpawn:
		err = m.refundBySpawn(ctx, at, id, of)
	case backByTwo:
		err = m.refundTwice(linked, at, s, of)
	case backByChild:
		var fl workflow.Flow[string, string]
		fl = workflow.Define("give-back", func(ctx workflow.Ctx, _ string) (string, error) {
			m.refunders.flows[workflow.Info(ctx).Ref.ID] = fl
			return "", m.refundDo(ctx, at, s, "refund", s.id, of)
		})
		_, err = workflow.Call(linked, id, fl, "")
	case backByLate:
		err = m.refundParked(linked, at, s)
	case backHalf:
		err = m.refundOfHalf(ctx, at, s, of)
	case backRest:
		if err = m.refundOfHalf(ctx, at, s, of); err == nil {
			err = m.refundDo(linked, at, s, id, s.id, of)
		}
	case backLooked, backOnlyDo:
		err = m.refundOfNothing(linked, at, s, way)
	case backLater:
		m.refunders.held = func() error { return m.refundDo(linked, at, s, id, s.id, of) }
		return nil
	default:
		err = m.refundDo(linked, at, s, id, s.id, of)
	}
	if held := m.refunders.held; held != nil { // of the call before
		m.refunders.held = nil
		err = errors.Join(err, held())
	}
	return err
}

// refundDo asks the bank with a key.
func (m *wordLife) refundDo(ctx workflow.Ctx, at place, s wordStep, id, desk string, of func() []*charge) error {
	_, err := workflow.Do(ctx, id, bankAct{name: "refund", provider: provider{true, func(ctx context.Context, _ string) (string, error) {
		return m.giveBack(desk+" "+callKey(ctx), at.at(s.id), of)
	}}}, "")
	return err
}

// refundTwice asks one provider, and then another one, which pays what still stands. When
// nobody knows what the first one did, the second is not asked: it could pay the same twice.
func (m *wordLife) refundTwice(ctx workflow.Ctx, at place, s wordStep, of func() []*charge) error {
	first := m.refundDo(ctx, at, s, s.id+"-back", s.id, of)
	if first != nil && !errors.Is(first, errNo) {
		return first
	}
	err := m.refundDo(ctx, at, s, s.id+"-back-again", s.id+"-again", of)
	if path := at.at(s.id); err == nil && m.doubts[path].why == aRefusedRefund { // the one that is done speaks for all
		delete(m.doubts, path)
	}
	return err
}

// idsOf asks the bank which charges those are.
func (m *wordLife) idsOf(ctx workflow.Ctx, id string, of func() []*charge) ([]string, error) {
	ids, err := workflow.Do(ctx, id, bankAct{name: "look", promise: promiseReads, provider: provider{false, func(context.Context, string) (string, error) {
		var ids []string
		for _, c := range of() {
			ids = append(ids, fmt.Sprint(slices.Index(m.charges, c)))
		}
		return strings.Join(ids, " "), nil
	}}}, "")
	return strings.Fields(ids), err
}

// refundBySpawn gives back with a child for each charge. Compensating says how: without a link,
// and with a key that is made from the id of the charge, here and in the Undo of the charge.
// To the library it is work like any other.
func (m *wordLife) refundBySpawn(ctx workflow.Ctx, at place, call string, of func() []*charge) error {
	ids, err := m.idsOf(ctx, call+"-look", of)
	if err != nil || len(ids) == 0 {
		return err
	}
	var fl workflow.Flow[string, string]
	fl = workflow.Define("give-back-by-id", func(ctx workflow.Ctx, id string) (string, error) {
		m.refunders.flows[workflow.Info(ctx).Ref.ID] = fl
		return workflow.Do(ctx, "refund", bankAct{name: refundByID, provider: provider{true, func(_ context.Context, id string) (string, error) {
			m.unclear = true // the order may say that the charge is not given back, and that the refund is not
			return m.giveBack(keyOfID(id), at.at(call), func() []*charge { return m.told(id) })
		}}}, id)
	})
	group, err := workflow.Spawn(ctx, call, fl, ids)
	if err != nil {
		return err
	}
	res, err := workflow.Wait(ctx, call+"-all", group.Done())
	if err == nil && res.Failed+res.Cancelled > 0 {
		err = fmt.Errorf("%d of %d refunds failed", res.Failed+res.Cancelled, group.Size())
	}
	return err
}

func keyOfID(id string) string { return "refund-" + id }

// refundOfHalf gives back a half of each charge. Compensating says of a refund of a part: "Make
// it an ordinary Do, let the Undo of the charge give back what is left of it, and let the Undo
// of the refund return nil".
func (m *wordLife) refundOfHalf(ctx workflow.Ctx, at place, s wordStep, of func() []*charge) error {
	ids, err := m.idsOf(ctx, s.id+"-look", of)
	for _, id := range ids {
		if err == nil {
			_, err = workflow.Do(ctx, s.id+"-half", bankAct{name: refundHalf, provider: provider{true, func(ctx context.Context, id string) (string, error) {
				m.unclear = true // to the library the half is work that is not given back
				return m.giveHalf(callKey(ctx), at.at(s.id+"-half"), m.charge(id))
			}}}, id)
		}
	}
	return err
}

// giveHalf is a request to give back a half of the charge.
func (b *wordBank) giveHalf(key, path string, c *charge) (string, error) {
	return b.giveBack(key, path, func() []*charge {
		switch {
		case c.back > 0:
			return nil
		case c.half: // another half, under another key
			return []*charge{c}
		}
		c.half = true
		b.say("  refund of %s: a half of charge %d is back", path, slices.Index(b.charges, c))
		return nil
	})
}

// refundOfNothing finds that a person gave the charge back before it. Compensating says: "A flow
// that finds by such a look that the work is undone already must still say so: with a Call of
// a child that looks and ends done". After a look alone "a run that ends on a permanent error
// says 'not given back', and undo.Run undoes the work once more".
func (m *wordLife) refundOfNothing(ctx workflow.Ctx, at place, s wordStep, way string) error {
	for _, c := range m.standing(at.at(s.id)) {
		c.back++
		m.count["a person gave a charge back before its refund"]++
		m.say("a person gives charge %d of %s back", slices.Index(m.charges, c), c.path)
	}
	look := func(ctx workflow.Ctx) error {
		_, err := m.idsOf(ctx, s.id+"-back", func() []*charge { return m.standing(at.at(s.id)) })
		return err
	}
	if way == backOnlyDo {
		m.unclear = true
		return look(ctx)
	}
	_, err := workflow.Call(ctx, s.id+"-back", workflow.Define("look", func(ctx workflow.Ctx, _ string) (string, error) { return "", look(ctx) }), "")
	return err
}

// leftUndo is the Undo of a charge that asks the bank what is left of it, and gives that back
// under a key that is made from its id.
type leftUndo struct{ bankUndo }

func (u leftUndo) Undo(_ context.Context, _, id string) error {
	c := u.bank.charge(id)
	_, err := u.bank.giveBack(keyOfID(id), c.path+" by undo", func() []*charge { return u.bank.told(id) })
	return err
}

// noUndo is the Undo of a refund that has no link: nothing is to be done.
type noUndo struct{ bankUndo }

func (noUndo) Undo(context.Context, string, string) error { return nil }

func (m *wordLife) refundActions() (out []undo.Action) {
	for _, act := range []workflow.Action[string, string]{
		leftUndo{bankUndo{stepRefunds, m.wordBank}}, noUndo{bankUndo{refundByID, nil}}, noUndo{bankUndo{refundHalf, nil}},
	} {
		a, ok := undo.Undoable(act)
		if !ok {
			m.Fatal("a refund has no undo")
		}
		out = append(out, a)
	}
	return out
}

// refundsAlone is an operator who turns to the run of a refund itself, below the order: they
// try to undo it, and to start it again, with a new key or without.
func (m *wordLife) refundsAlone() {
	for _, l := range m.view().Children {
		fl, isHeard := m.refunders.flows[l.Run]
		if late, ok := m.waiting[l.Run]; ok {
			fl = late
		} else if !isHeard {
			continue
		}
		v, err := m.read(l.Run)
		if err == nil && v.Status == journal.RunWaiting { // its call is over, and it goes on now
			m.goOn(v)
			v, err = m.read(l.Run)
		}
		if err != nil {
			m.Fatal(err, m.log)
		}
		m.undoRefund(v)
		m.resetRefund(v, fl, isHeard)
	}
}

func (m *wordLife) undoRefund(v journal.View) {
	before := len(m.log)
	res, err := undo.Run(bg, m.st, v.Run, m.actions())
	m.count["a refund was to be undone by itself"]++
	m.say("undo of the refund alone: %v, %v", res.Undone, err)
	if isLinked := v.Flow != "give-back-by-id"; isLinked && !errors.Is(err, workflow.ErrMisuse) {
		m.lie("undo takes the run of a refund", "%v", err)
	}
	if len(m.log) != before+1 {
		m.lie("an undo of a refund moved money", "%v", err)
	}
}

// resetRefund starts it again from the call that failed. When the order has the end of the refund
// (isHeard), the library must refuse: the order would never hear of the other end.
func (m *wordLife) resetRefund(v journal.View, fl workflow.Flow[string, string], isHeard bool) {
	failed := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Status == journal.StatusFailed })
	if failed < 0 || !v.Status.Stopped() {
		return
	}
	req := journal.ResetRequest{From: v.Records[failed].Key, Now: m.over.Now()}
	if m.deaths.Intn(2) == 0 {
		req.NextKey = []string{req.From}
	}
	begun, err := m.st.Begin(bg, journal.BeginRequest{Run: v.Run, Operator: true, Now: m.over.Now()})
	if err != nil {
		m.Fatal(err, m.log)
	}
	_, err = m.st.Reset(bg, v.Run, begun.Lease, req)
	m.say("reset of the refund alone, %s, new key %v: %v", v.Status, req.NextKey, err)
	if err != nil {
		if !errors.Is(err, workflow.ErrMisuse) {
			m.lie("a refused reset of a refund by itself is ErrMisuse", "%v", err)
		}
		m.count["a reset of a refund by itself was refused"]++
		if _, err := m.st.Settle(bg, begun.Lease, journal.Settlement{Run: v.Run, Abandon: true, Now: m.over.Now()}); err != nil {
			m.Fatal(err, m.log)
		}
		return
	}
	if isHeard {
		m.lie("a refund whose end the order has was reset by itself", "%s", v.Run)
	}
	m.count["a refund was reset by itself"]++
	m.changed = "a reset of the refund alone"
	_, err = workflow.RunInline(bg, fl, m.inputOf(v), workflow.Store(m.st), workflow.Clock(m.over), workflow.RunIDOf(v.Run))
	m.say("the refund alone ends: %v", err)
}
