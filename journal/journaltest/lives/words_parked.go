package lives

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// parkedTime is the time that a Call of a parked child gets.
const parkedTime = time.Minute

// parked is the flow of a child that waits before it does its work, or between a look and the
// work. Its Call may be over by then, and so may be all that its parent did after it.
func (m *wordLife) parked(name string, first, work func(workflow.Ctx) (string, error)) workflow.Flow[string, string] {
	var fl workflow.Flow[string, string]
	fl = workflow.Define(name, func(ctx workflow.Ctx, _ string) (string, error) {
		m.waiting[workflow.Info(ctx).Ref.ID] = fl
		if first != nil {
			if _, err := first(ctx); err != nil {
				return "", err
			}
		}
		if _, err := workflow.Wait(ctx, "over", isOver); err != nil {
			return "", err
		}
		return work(ctx)
	}, workflow.Accepts(isOver))
	return fl
}

// callParked calls a child that charges when it goes on.
func (m *wordLife) callParked(ctx workflow.Ctx, path string, s wordStep) (string, error) {
	pay := m.parked("pay-"+s.id, nil, func(ctx workflow.Ctx) (string, error) {
		at := m.whereIsChild(ctx, path)
		return workflow.Do(ctx, "charge", bankAct{name: stepParked, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
			return m.ask(charge{path: at.at("charge"), run: at.run, what: stepParked, desk: s.id, key: callKey(ctx), gen: at.gen, try: at.attempt})
		}}}, "")
	})
	return workflow.Call(ctx, s.id, pay, "", workflow.Timeout(parkedTime), workflow.Detach())
}

// whereIsChild is whereIs for a child that may run on its own: what the order says of itself
// is not about it.
func (m *wordLife) whereIsChild(ctx workflow.Ctx, path string) place {
	v, err := m.read(workflow.Info(ctx).Ref.ID)
	if err != nil {
		m.Fatal(err, m.log)
	}
	return place{v.Run, path, v.Attempt, v.Generation}
}

// ofNewestKey is what stands at the path of a call but for the work of a child that a new key
// replaced: a refund of the call speaks for the new child alone, and undo gives the rest back.
func (m *wordLife) ofNewestKey(path string) []*charge {
	return slices.DeleteFunc(m.standing(path), func(c *charge) bool { return c.replaced || m.leftBehind[c.run] })
}

// refundParked gives back with a child that goes on later. It asks the bank then what stands,
// or it asked before it waited, and gives back that.
func (m *wordLife) refundParked(ctx workflow.Ctx, at place, s wordStep) error {
	path, seen := at.at(s.id), ""
	var look func(workflow.Ctx) (string, error)
	if s.looksFirst {
		look = func(ctx workflow.Ctx) (string, error) {
			var err error
			seen, err = workflow.Do(ctx, "look", bankAct{name: "look", promise: promiseReads, provider: provider{false, func(context.Context, string) (string, error) {
				var ids []string
				for _, c := range m.ofNewestKey(path) {
					ids = append(ids, strconv.Itoa(slices.Index(m.charges, c)))
				}
				return strings.Join(ids, " "), nil
			}}}, "")
			return seen, err
		}
	}
	back := m.parked("give-back-"+s.id, look, func(ctx workflow.Ctx) (string, error) {
		return workflow.Do(ctx, "refund", bankAct{name: "refund", provider: provider{true, func(ctx context.Context, _ string) (string, error) {
			return m.giveBack(s.id+" "+callKey(ctx), path, func() (out []*charge) {
				if !s.looksFirst {
					return m.ofNewestKey(path)
				}
				for _, id := range strings.Fields(seen) {
					out = append(out, m.charge(id))
				}
				return out
			})
		}}}, "")
	})
	_, err := workflow.Call(ctx, s.id+"-back", back, "", workflow.Timeout(parkedTime), workflow.Detach())
	return err
}

// passTime lets something happen while the order waits for a child: the child goes on, or the
// time of its Call is over. It reports whether the order has something to do again.
func (m *wordLife) passTime() bool {
	var waiting []journal.View
	for _, v := range m.stragglers() {
		if m.isParked(v.Run) {
			waiting = append(waiting, v)
		}
	}
	if len(waiting) == 0 {
		return false
	}
	if m.late != nil && m.view().Attempt == 1 {
		if v, goes := m.late.goesOn(waiting); goes {
			m.goOn(v)
			return true
		}
	} else if m.deaths.Intn(3) == 0 {
		m.goOn(waiting[m.deaths.Intn(len(waiting))])
		return true
	}
	m.over.Pass(2 * parkedTime)
	m.say("the time of a call is over, and its child still waits")
	m.count["a call timed out before its child did anything"]++
	m.doubt("", "a child that goes on later")
	return true
}

func (m *wordLife) isParked(run workflow.RunID) bool {
	_, ok := m.waiting[run]
	return ok
}

// goOn lets a parked child do its work, as a worker of its own would.
func (m *wordLife) goOn(v journal.View) {
	m.count["a parked child went on"]++
	m.say("child %s goes on", v.Flow)
	_, err := m.st.Deliver(bg, v.Run, journal.Record{ID: isOver.Name(), Output: []byte(`"now"`), DeliveryID: "over", At: m.host().Now()})
	if err != nil {
		m.Fatal(err, m.log)
	}
	for {
		_, err = workflow.RunInline(bg, m.waiting[v.Run], m.below.inputOfRun(v.Run), workflow.Store(m.coded(m.st)), workflow.Clock(m.host()), workflow.RunIDOf(v.Run))
		if !m.codecs.comesBack(err) { // else the next host has all keys
			break
		}
	}
	m.say("child %s ends: %v", v.Flow, err)
}

// resetUndo is an operator who starts an undo run again, with a new key or without. The
// library may refuse; what it takes may not give anything back twice.
func (m *wordLife) resetUndo() {
	plan, err := undo.Plan(bg, m.coded(m.st), m.id, m.actions())
	if err != nil || len(plan.Effects) == 0 {
		return
	}
	id := plan.Effects[m.deaths.Intn(len(plan.Effects))].Undo.ID
	v, err := m.read(id)
	if errors.Is(err, journal.ErrNotFound) {
		return
	}
	if err != nil {
		m.Fatal(err, m.log)
	}
	if len(v.Records) == 0 || !v.Status.Stopped() {
		return
	}
	req := journal.ResetRequest{From: v.Records[0].Key, Now: m.host().Now()}
	if m.deaths.Intn(2) == 0 {
		req.NextKey = []string{req.From}
	}
	begun, err := m.st.Begin(bg, journal.BeginRequest{Run: id, Operator: true, Now: m.host().Now()})
	if err != nil {
		m.Fatal(err, m.log)
	}
	_, err = m.st.Reset(bg, id, begun.Lease, req)
	m.say("reset of the undo run of %s, new key %v: %v", v.UndoOf, req.NextKey, err)
	if err != nil {
		m.count["a reset of an undo run was refused"]++
		set := journal.Settlement{Run: id, Abandon: true, Now: m.host().Now()}
		if _, err := m.st.Settle(bg, begun.Lease, set); err != nil {
			m.Fatal(err, m.log)
		}
		return
	}
	m.count["an undo run was reset"]++
	m.undoReset = true
	clear(m.undone) // it may be at it once more
	if len(req.NextKey) > 0 {
		m.count["an undo run got a new key"]++
	}
}

// When the child that charges goes on.
const (
	payInTime      = iota
	payAfterCall   // its Call is over, and its refund waits
	payAfterRefund // the Call of its refund is over too, and the refund did nothing yet
	payLast        // the refund did all it does before
	waysToPay
)

// What the bank says to a refund, as the numbers that giveBack draws.
const (
	refundUnheard = 80
	refundRefused = 90
)

// lateFacts are the first attempt of an order of one call, whose child charges when it goes
// on, and whose refund is a child that goes on later too.
type lateFacts struct {
	pay          int
	backInTime   bool
	isUndoneNext bool // nothing else happens before the undo
}

const lateScripts = waysToPay * 2 * 2 * 3 * 2 * 2 * 2

// lateScript is the order that the seed names: the seeds go through all there are.
func (m *wordLife) lateScript(seed int64) {
	n := int(spread(seed, lateScripts))
	draw := func(of int) int {
		x := n % of
		n /= of
		return x
	}
	m.late = &lateFacts{pay: draw(waysToPay), backInTime: draw(2) == 0}
	b := m.top
	b.steps, b.job = b.steps[:1], false
	b.failsUntil(2)
	s := &b.steps[0]
	s.what, s.kid, s.back, s.backBy, s.goesOn, s.looksFirst = stepParked, nil, true, "child", true, draw(2) == 1
	says := []int{answers, refundUnheard, refundRefused}[draw(3)]
	m.refundSays = &says
	m.next = map[int]int{1: []int{answers, madeUnheard}[draw(2)]}
	b.end = []string{"no", "done"}[draw(2)]
	m.late.isUndoneNext = draw(2) == 0
}

func isRefund(v journal.View) bool { return strings.HasPrefix(v.Flow, "give-back-") }

// goesOn is the child that goes on while the order waits for one, if any does.
func (f *lateFacts) goesOn(waiting []journal.View) (journal.View, bool) {
	refund := slices.IndexFunc(waiting, isRefund)
	pay := slices.IndexFunc(waiting, func(v journal.View) bool { return !isRefund(v) })
	switch {
	case refund < 0 && pay >= 0 && f.pay == payInTime, refund >= 0 && pay >= 0 && f.pay == payAfterCall:
		return waiting[pay], true
	case refund >= 0 && f.backInTime:
		return waiting[refund], true
	}
	return journal.View{}, false
}

// isNext reports whether the child is one to go on after the attempt: the refunds go first or the charges do, and
// the others once none of those is left. Each generation may have left some of both.
func (f *lateFacts) isNext(m *wordLife, v journal.View) bool {
	if f == nil {
		return false
	}
	isFirst := func(o journal.View) bool { return isRefund(o) == (f.pay == payLast) }
	return isFirst(v) || !slices.ContainsFunc(m.stragglers(), func(o journal.View) bool { return m.isParked(o.Run) && isFirst(o) })
}
