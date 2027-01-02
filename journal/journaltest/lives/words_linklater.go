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
	linkForgotten     = "a refund had no link any more after a reset"
	linkOnCall        = "a child asked for the refund whose link comes or goes"
	refusedOnceBack   = "a refund that had worked without its link was refused with it"
	linkRefuses       = "a reset over a refund that had its link later was refused"
)

// linkLater is a life whose code forgot workflow.Compensating at a refund, before a reset or after
// it. The other attempts send the same refund, under the same key and with its link: there is one
// refund, and it is no work of the order in any attempt. A no answers every try under its key: none
// of them did anything, and a refund that is sent after it is another one, under another key. But
// a no to a refund that the order was told of settles nothing: the bank has the money no more.
type linkLater struct {
	path     string // of the charge
	from     int    // the first attempt of the order that has the link, or has it no more
	forgets  bool   // the attempts before from have the link, and not the later ones
	reset    string // the call that the resets before it begin from
	hasUndo  bool   // the refund has an Undo, which undo may use while it knows of no link
	isLinked bool   // a try with the link gave the money back, or may have
	isDone   bool   // the order saved the answer to one of those
	isNo     bool   // the bank said no to the last refund
	isAgain  bool   // it said so of one that it had made without the link, and that had the link now
	byChild  bool   // a child asks for the refund, and the link is on its Call
	key      string // of the last refund: one under another key is another refund
}

// linkRefundLater makes the order, or its child, a charge that is given back. The seed names what
// the bank says to the charge and to the refunds, which attempts have the link, from where the order
// is started again, and whether the refund has an Undo. That makes 1536 orders. byChild says that a child asks for the refund.
func (m *wordLife) linkRefundLater(seed int64, byChild bool) {
	const orders = 2 * 4 * 4 * 2 * 3 * 2 * 2 * 2
	draw := seedDraw(spread(seed, orders))
	s := &m.top.steps[0]
	l := &linkLater{path: s.id, byChild: byChild}
	m.next = map[int]int{1: []int{answers, madeUnheard}[draw(2)]}
	first, last := allRefundAnswers[draw(4)], allRefundAnswers[draw(4)]
	l.from = 2 + draw(2)
	where := draw(3)
	l.hasUndo = draw(2) == 1
	m.refundsSay = []int{first, last}
	if draw(2) == 1 { // the refund is sent twice with one answer before the last
		m.refundsSay = []int{first, first, last}
	}
	l.forgets = draw(2) == 1
	m.isScripted, m.named, m.linkLater, m.heard = true, l.from, l, map[string]bool{}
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

// request is the reset before the attempt from which the code is another.
func (l *linkLater) request(v journal.View) (journal.ResetRequest, bool) {
	has := slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == l.reset })
	return journal.ResetRequest{From: l.reset}, has && v.Generation == 1 && v.Attempt < l.from
}

// refundLinked gives the charge back, with the link or without it as the attempt has it.
func (m *wordLife) refundLinked(ctx workflow.Ctx, at place, s wordStep, call workflow.CallRef, of func() []*charge) error {
	l, path := m.linkLater, at.at(s.id)
	hasLink := (m.view().Attempt >= l.from) != l.forgets
	if hasLink {
		ctx = workflow.Compensating(ctx, call)
	} else { // to the library the charge stands
		m.doubt(path, withoutLink)
	}
	refund := bankAct{name: refundLinkedLater, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
		key := s.id + " " + callKey(ctx)
		wasHeard := m.heard[key]
		back, said := m.giveBack(key, path, of)
		if wasHeard && errors.Is(said, errNo) {
			if hasLink && !l.isDone { // to the library the charge may be back, and the refund stands beside it: a no settles a try with no answer
				l.isLinked = false
				m.doubt(path, withoutLink)
				m.count[refusedOnceBack]++
				l.isAgain = true
			}
			return back, said
		}
		l.isNo, l.isAgain = errors.Is(said, errNo), false
		l.isLinked = !l.isNo && (hasLink || l.isLinked && callKey(ctx) == l.key)
		l.isDone = l.isDone && callKey(ctx) == l.key
		l.key = callKey(ctx)
		return back, said
	}}}
	// A process may die between the answer and the save, and then the order was told nothing.
	send := func(ctx workflow.Ctx, id string) (string, error) {
		out, err := workflow.Do(ctx, id, refund, "")
		if err == nil {
			m.heard[s.id+" "+l.key], l.isDone = true, l.isDone || hasLink
		}
		return out, err
	}
	var err error
	if l.byChild {
		m.count[linkOnCall]++
		fl := workflow.Define("give-back-later", func(ctx workflow.Ctx, _ string) (string, error) {
			return send(ctx, "refund")
		})
		_, err = workflow.Call(ctx, s.id+"-back", fl, "")
	} else {
		_, err = send(ctx, s.id+"-back")
	}
	if l.isLinked || l.isNo {
		delete(m.doubts, path+"-back")
	} else { // to the library the refund is work beside the charge
		m.doubt(path+"-back", withoutLink)
	}
	switch {
	case err != nil:
	case hasLink: // it speaks for the whole charge, whatever was heard before
		delete(m.doubts, path)
		if !l.forgets {
			m.count[linkedNow]++
		}
	case l.isLinked:
		m.count[linkForgotten]++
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

// holdLinked holds that nobody takes the refund for work of the order once a try had its link:
// not Standings, not undo, and not the refusal of a reset that would go back over it.
func (m *wordLife) holdLinked(all []journal.Standing, names []string) {
	l := m.linkLater
	if l != nil && l.isAgain && !m.tookNewKey && !m.pruned {
		for _, s := range all {
			if pathOf(s.Path+"/"+s.Record.Key) == l.path && s.Done && s.Word == "" && !s.Pruned && !s.Live && !s.Gone {
				m.lie("Standings is sure that a charge stands, and the bank refused its refund since it is back", "%s; it says %s", l.path, wordsOn(all))
			}
		}
	}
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
