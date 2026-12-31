package engine_test

import (
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// The operator of a story (see TestRandomOrdersOnTheEngine). They act whenever the
// workers have nothing to do. A question the engine asks them they answer with what
// its words offer; at any other time they do something at random.

// maxSteps is how often they act in one story.
const maxSteps = 14

// live tells the story: up to maxSteps acts of the operator, until a rule did not
// hold or they made a new order.
func (s *orderSim) live() {
	for step := range maxSteps {
		if s.broken() || s.over {
			return
		}
		s.r.idle(s.r.eng)
		v, err := s.view(s.order.ID)
		if err != nil {
			s.r.t.Fatal(err)
		}
		s.logf("-- step %d: order a%d %s %v", step, v.Attempt, v.Status, v.Err)
		s.act(v)
	}
}

func (s *orderSim) broken() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fault != ""
}

// act is one step. v is the order as it stands.
func (s *orderSim) act(v journal.View) {
	switch {
	case v.Status == journal.RunWaiting && s.rand(3) > 0:
		if s.oneIn(2) {
			s.signalSome()
		} else {
			s.r.advance(2 * time.Minute)
			s.logf("== two minutes pass")
		}
		return
	case v.Status == journal.RunChanged:
		if strings.Contains(v.Err.Code, journal.CodeUnsettled) {
			s.follow(s.order.ID, v.Err.Msg)
			return
		}
		s.fail("changed", "%+v", v.Err) // the story ends after this step
	}
	points := []string{journal.FromStart}
	for _, rec := range v.Records {
		if rec.RunsOrWaits() {
			points = append(points, rec.Key)
		}
	}
	if s.oneIn(3) {
		s.signalSome()
	}
	if s.oneIn(5) && s.actBelow() {
		return
	}
	s.resetOrder(points)
}

// actBelow cancels or resets one run below the order by itself, and reports whether
// there was one.
func (s *orderSim) actBelow() bool {
	flow := []string{payName, orderName, refundName, leafName}[s.rand(4)]
	runs := s.r.runsOf(flow)
	if len(runs) == 0 {
		return false
	}
	run := runs[s.rand(len(runs))].ID
	if run == s.order.ID {
		return false
	}
	if s.oneIn(2) {
		err := s.r.eng.Cancel(s.r.ctx, workflow.RunRef{Flow: flow, ID: run})
		s.logf("== cancel %s %s alone: %v", flow, run, err)
	} else if err := s.reset(run, journal.ResetRequest{From: journal.FromStart}); err != nil && strings.Contains(err.Error(), "NextKey(") {
		s.follow(run, err.Error())
	}
	s.r.idle(s.r.eng)
	return true
}

// resetOrder resets the order from one of the points, half of the times while one
// of its flows is paused, and follows a refusal.
func (s *orderSim) resetOrder(points []string) {
	paused := s.oneIn(2)
	flow := backend.PauseTarget{Flow: []string{orderName, topName, payName}[s.rand(3)]}
	if paused {
		_ = s.r.eng.Pause(s.r.ctx, flow)
	}
	from := points[s.rand(len(points))]
	req := journal.ResetRequest{From: from, KeepDone: s.oneIn(4)}
	if err := s.reset(s.order.ID, req); errors.Is(err, workflow.ErrMisuse) {
		s.follow(s.order.ID, err.Error())
	}
	if paused {
		s.signalSome()
		if s.oneIn(3) {
			s.r.advance(2 * time.Minute)
		}
		_ = s.r.eng.Unpause(s.r.ctx, flow)
	}
}

// signalSome sends their signal to half of the runs that wait for it.
func (s *orderSim) signalSome() {
	for _, flow := range []string{leafName, refundName} {
		for _, run := range s.r.runsOf(flow) {
			if run.Status == journal.RunWaiting && s.oneIn(2) {
				err := workflow.Send(s.r.ctx, s.r.eng, workflow.RunRef{Flow: flow, ID: run.ID}, sigGo, in{})
				s.logf("== signal %s %s %v", flow, run.ID, err)
			}
		}
	}
	s.r.idle(s.r.eng)
}

// reset resets a run, checks the words of a refusal, and keeps what the operator
// takes on himself: a NextKey, or a run below the order reset by itself.
func (s *orderSim) reset(run workflow.RunID, req journal.ResetRequest) error {
	err := s.r.eng.Reset(s.r.ctx, workflow.RunRef{ID: run}, req)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil && run != s.order.ID {
		s.markAloneLocked(run)
	}
	s.logfLocked("== reset %s from %s next %q keep done %v: %v", run, req.From, req.NextKey, req.KeepDone, err)
	var refusal *journal.ForwardError
	if errors.As(err, &refusal) {
		s.checkListLocked(refusal)
	}
	if err == nil && len(req.NextKey) > 0 {
		for _, p := range s.payments {
			p.agreed = true
		}
	}
	return err
}

// checkListLocked holds a refusal to the provider: the run of a charge nobody gave back is
// on its list with work that is not given back; and what the list says was given back was.
func (s *orderSim) checkListLocked(refusal *journal.ForwardError) {
	for _, p := range s.payments {
		if !p.refunded && !slices.ContainsFunc(refusal.Effects, func(e journal.Effect) bool { return e.Run == p.run && e.State != journal.EffectGivenBack }) {
			s.failLocked("not on the list", "%s of %s stands: %v", p.key, p.run, refusal)
		}
	}
	for _, e := range refusal.Effects {
		if e.State != journal.EffectGivenBack {
			continue
		}
		asked, back := false, false // none asked: the charge was never made
		for _, p := range s.payments {
			if p.run == e.Run && p.attempt == e.Attempt {
				asked, back = true, back || p.refunded
			}
		}
		if asked && !back {
			s.failLocked("not given back", "%v: %v", e, refusal)
		}
	}
}

// resetAlone reports whether the operator reset a run, or one above it, by itself.
func (s *orderSim) resetAlone(run workflow.RunID) bool {
	for run != "" {
		s.mu.Lock()
		alone := s.alone[run]
		s.mu.Unlock()
		v, err := s.view(run)
		if alone || err != nil || v.Parent == nil {
			return alone
		}
		run = v.Parent.Run
	}
	return false
}

// markAloneLocked marks a run the operator reset by itself, and those below it.
func (s *orderSim) markAloneLocked(run workflow.RunID) {
	s.alone[run] = true
	v, err := s.view(run)
	if err != nil {
		return
	}
	for _, stretch := range append([]journal.Stretch{{Children: v.Children}}, v.Past...) {
		for _, c := range stretch.Children {
			s.markAloneLocked(c.Run)
		}
	}
}

// follow does what a refusal offers, and what the refusal of that offers, until a
// reset is taken or a new order is the only way on.
func (s *orderSim) follow(run workflow.RunID, words string) {
	for range 10 {
		again, others := offeredResets(run, words)
		if strings.Contains(words, "only goes forward") && (len(again) == 0 || s.oneIn(3)) {
			s.over = run == s.order.ID
			s.logf("== a new order")
			return
		}
		offers := append(again, others...)
		if len(offers) == 0 {
			s.fail("no way on", "%s", words)
			return
		}
		take := offers[0]
		if len(offers) > 1 && offers[1].run != offers[0].run && offers[1].run == s.order.ID && s.oneIn(2) {
			take = offers[1]
		}
		err := s.reset(take.run, take.req)
		if err == nil || errors.Is(err, journal.ErrLeaseLost) || errors.Is(err, workflow.ErrRunEnded) {
			return
		}
		if words, run = err.Error(), take.run; strings.Contains(words, "took the end of") {
			return
		}
	}
	s.fail("never ends", "%s", words)
}

// offeredReset is a reset the words of a refusal write out.
type offeredReset struct {
	run workflow.RunID
	req journal.ResetRequest
}

var (
	resetWith  = regexp.MustCompile(`reset (?:run (\S+) )?from (\S+) with (?:NextKey\(([^)]*)\))?(?: and )?(KeepDone)?`)
	resetAgain = regexp.MustCompile(`reset from (\S+)( with KeepDone)?, which (?:sends it again|was made after)`)
)

// offeredResets reads the resets a refusal of run offers out of its words, as a person
// does: that following them leads on is what this test is about, so it does not take
// the way on from the error's data. again are those that send a refund once more, in the
// words of an order that only goes forward.
func offeredResets(run workflow.RunID, words string) (again, others []offeredReset) {
	if strings.Contains(words, "only goes forward") {
		for _, m := range resetAgain.FindAllStringSubmatch(words, -1) {
			again = append(again, offeredReset{run, journal.ResetRequest{From: m[1], KeepDone: m[2] != ""}})
		}
	}
	for _, m := range resetWith.FindAllStringSubmatch(words, -1) {
		o := offeredReset{run, journal.ResetRequest{From: m[2], KeepDone: m[4] != ""}}
		if m[1] != "" {
			o.run = workflow.RunID(m[1])
		}
		for _, key := range strings.Split(m[3], ", ") {
			if key != "" {
				o.req.NextKey = append(o.req.NextKey, strings.Trim(key, `"`))
			}
		}
		others = append(others, o)
	}
	return again, others
}
