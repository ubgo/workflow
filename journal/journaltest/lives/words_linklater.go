package lives

import (
	"context"
	"errors"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

const (
	refundLinkedLater = "refund-linked-later"
	withoutLink       = "a refund without its link"
	linkedNow         = "a refund had its link only after a reset"
	linkRefuses       = "a reset over a refund that had its link later was refused"
)

// linkLater is a life whose code forgot workflow.Compensating at a refund. A later attempt sends
// the same refund again, under the same key and with its link: there is one refund, and it is no
// work of the order in any attempt.
type linkLater struct {
	path     string // of the charge
	from     int    // the first attempt of the order that has the link
	reset    string // the call that the resets before it begin from
	hasUndo  bool   // the refund has an Undo, which undo may use while it knows of no link
	isLinked bool   // the link was sent
}

// linkRefundLater makes the order, or its child, a charge that is given back. The seed names what
// the bank says to the charge, to the first refund and to the one with the link, which attempt has
// it, from where the order is started again, and whether the refund has an Undo. That makes 768
// orders.
func (m *wordLife) linkRefundLater(seed int64) {
	const orders = 2 * 4 * 4 * 2 * 3 * 2 * 2
	draw := seedDraw(spread(seed, orders))
	s := &m.top.steps[0]
	l := &linkLater{path: s.id}
	m.next = map[int]int{1: []int{answers, madeUnheard}[draw(2)]}
	first, linked := allRefundAnswers[draw(4)], allRefundAnswers[draw(4)]
	l.from = 2 + draw(2)
	where := draw(3)
	l.hasUndo = draw(2) == 1
	m.refundsSay = []int{first, linked}
	if draw(2) == 1 { // the attempt with the link sends a refund whose answers before were lost, or not
		m.refundsSay = []int{first, first, linked}
	}
	m.isScripted, m.named, m.linkLater = true, l.from, l
	s.what, s.kid, s.back, s.backBy, s.backOnce, s.backDone, s.retry = stepRefunds, nil, true, "", false, false, false
	m.top.steps, m.top.job, m.top.end = m.top.steps[:1], false, "no"
	if (seed+seed/orders)%2 == 0 {
		m.top.next = nil
	}
	switch where {
	case 0:
		l.reset = s.id + "#0"
	case 1:
		l.reset = s.id + "-back#0"
	default: // a child does all of it, and is started again as a whole
		l.path, l.reset = "both/"+s.id, "both#0"
		kid := &wordBody{name: "flow-both", steps: []wordStep{*s}, end: "no"}
		*s = wordStep{id: "both", what: stepChild, kid: kid, goesOn: s.goesOn}
	}
}

// request is the reset before the attempt that has the link.
func (l *linkLater) request(v journal.View) (journal.ResetRequest, bool) {
	has := slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == l.reset })
	return journal.ResetRequest{From: l.reset}, has && v.Generation == 1 && v.Attempt < l.from
}

// refundLinked gives the charge back, with the link or without it as the attempt has it.
func (m *wordLife) refundLinked(ctx workflow.Ctx, at place, s wordStep, call workflow.CallRef, of func() []*charge) error {
	l, path := m.linkLater, at.at(s.id)
	isLinked := m.view().Attempt >= l.from
	if isLinked {
		ctx, l.isLinked = workflow.Compensating(ctx, call), true
		delete(m.doubts, path+"-back")
	} else { // to the library the charge stands, and the refund is work beside it
		m.doubt(path, withoutLink)
		m.doubt(path+"-back", withoutLink)
	}
	_, err := workflow.Do(ctx, s.id+"-back", bankAct{name: refundLinkedLater, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
		return m.giveBack(s.id+" "+callKey(ctx), path, of)
	}}}, "")
	if isLinked && err == nil { // it speaks for the whole charge, whatever was heard before
		delete(m.doubts, path)
		m.count[linkedNow]++
	}
	return err
}

// linkedUndo is the Undo of the refund: it takes the money again.
type linkedUndo struct {
	bankUndo
	m *wordLife
}

func (u linkedUndo) Undo(context.Context, string, string) error {
	if u.m.linkLater.isLinked && !u.m.tookNewKey {
		u.m.lie("undo undoes a refund, and takes the money again", "%s", u.m.linkLater.path)
	}
	return nil
}

func (m *wordLife) linkActions() (out []undo.Action) {
	acts := []workflow.Action[string, string]{leftUndo{bankUndo{stepRefunds, m.wordBank}}}
	if m.linkLater.hasUndo {
		acts = append(acts, linkedUndo{bankUndo{refundLinkedLater, nil}, m})
	}
	for _, act := range acts {
		a, ok := undo.Undoable(act)
		if !ok {
			m.Fatal("a refund has no undo")
		}
		out = append(out, a)
	}
	return out
}

// holdLinked holds that nobody takes the refund for work of the order since its link was sent:
// not Standings, not undo, and not the refusal of a reset that would go back over it.
func (m *wordLife) holdLinked(all []journal.Standing, names []string) {
	l := m.linkLater
	if l == nil || !l.isLinked || m.tookNewKey || m.pruned {
		return
	}
	back := l.path + "-back"
	for _, s := range all {
		if pathOf(s.Path+"/"+s.Record.Key) == back && s.Word != journal.UndoneDone {
			m.lie("Standings takes a refund for work of its own", "%s; it says %s", back, wordsOn(all))
		}
	}
	if slices.ContainsFunc(names, func(name string) bool { return pathOf(name) == back }) {
		m.lie("undo takes a refund for work of its own", "%s; it names %v", back, names)
	}
	v := m.view()
	if v.Generation > 1 || !v.Status.Stopped() {
		return
	}
	_, err := journal.PlanReset(v, journal.ResetRequest{From: journal.FromStart}, m.read)
	var refused *journal.ForwardError
	if !errors.As(err, &refused) {
		return
	}
	m.count[linkRefuses]++
	for _, e := range refused.Effects {
		if pathOf(e.Path+"/"+e.Key) == back {
			m.lie("the refusal of a reset takes a refund for work of its own", "%+v", refused.Effects)
		}
	}
}
