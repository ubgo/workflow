package journaltest

import (
	"bytes"
	"cmp"
	"encoding/json"
	"slices"
	"strings"

	"github.com/ubgo/workflow/journal"
)

func (s *story) stretches(v journal.View) []journal.Stretch {
	out := []journal.Stretch{{Generation: v.Generation, Records: v.Records, Children: v.Children}}
	for _, p := range v.Past {
		if p.Continued {
			out = append(out, p)
		}
	}
	return out
}

// answer is what a call returned.
func (s *story) answer(v journal.View, r journal.Record) string {
	return strings.Trim(string(s.open(v, journal.PayloadOutput, r.OutputCodec(), r.Output)), `"`)
}

// check is what holds after every step.
func (s *story) check() {
	s.Helper()
	s.bank.mu.Lock()
	defer s.bank.mu.Unlock()
	if s.bank.broken != "" {
		s.die("%s", s.bank.broken)
	}
	if s.bank.twice != "" {
		s.die("given back twice: %s", s.bank.twice)
	}
	live := map[string]int{}
	for id, req := range s.bank.effects {
		if s.bank.stands(id) {
			live[req]++
		}
	}
	for req, n := range live {
		if n > 1 && strings.HasSuffix(req, renewal) {
			s.count["charged again by a later generation"]++
		}
		if n > 1+s.bank.extra[req] && !strings.HasPrefix(req, "hold ") { // a Run that runs again is another effect
			s.die("%q has %d live effects, and an operator gave it a new key %d times", req, n, s.bank.extra[req])
		}
	}
	s.count["refund"] = len(s.bank.undone)
	s.count["refunded already"] = s.bank.said
	for name, n := range s.bank.closed {
		s.count[name+" closed after the work"] = n
	}
	s.count["believed a no"] = s.bank.believed
	s.count["paid another way"] = s.bank.otherWay
	s.count["given back and paid another way"] = s.bank.backFirst
	s.count["unclear charge given back"] = s.bank.mayBe
	s.count["given back after a no to an older charge"] = s.bank.refused
	s.count["refund of nothing"] = s.bank.nothing
	s.count["refund by order"] = s.bank.byOrder
	s.count["older work of a failed child given back"] = s.bank.olderBack
	s.count["another card after a no"] = s.bank.otherCard
	for _, run := range s.given {
		s.undid(s.view(run), map[string]bool{})
	}
	s.undid(s.view(s.name), map[string]bool{})
}

// sealed holds a record of an encrypted run to its codec: no payload of it is
// saved in the clear. The end of a child that the journal delivers is the
// journal's own JSON around the child's saved bytes, so each child's output is
// held to the codec it names; its error text is saved in plain on purpose, and
// the base64 of sealed bytes may spell anything.
func (s *story) sealed(v journal.View, r journal.Record) {
	s.Helper()
	clear := func(b []byte, codec string) bool {
		return bytes.Contains(b, []byte("round")) && codec != journal.JSONCodec
	}
	if _, ok := journal.AddressOf(strings.TrimPrefix(r.Key, "~in/")); ok || isEnd(r.ID) {
		var g journal.GroupEnd
		var e journal.ChildEnd
		var ends []journal.ChildEnd
		if json.Unmarshal(r.Output, &g) == nil && g.Children != nil {
			ends = g.Children
		} else if json.Unmarshal(r.Output, &e) == nil {
			ends = []journal.ChildEnd{e}
		} else {
			s.die("%s of %s is not a child's end: %q", r.Key, v.Run, r.Output)
		}
		for _, e := range ends {
			if clear(e.Out, e.Codec) {
				s.die("%s of %s holds the output of child %s in the clear", r.Key, v.Run, e.Ref.ID)
			}
		}
		return
	}
	if clear(r.Output, cmp.Or(r.OutCodec, r.Codec)) || clear(v.Inputs[r.Key], r.Codec) { // a record that names no codec counts as sealed by none
		s.die("%s of %s is saved in the clear", r.Key, v.Run)
	}
}

func isEnd(id string) bool {
	_, ok := journal.AddressOf(id)
	return ok
}

// undid holds every finished compensation of a run and its children to the
// bank: what it says it undid is undone (the bank is locked). The history of each has
// every attempt once.
func (s *story) undid(v journal.View, seen map[string]bool) {
	s.Helper()
	parts := map[[2]int]bool{}
	for _, p := range v.Past {
		if at := [2]int{p.Generation, p.Attempt}; parts[at] {
			s.die("the history of %s has generation %d of attempt %d twice", v.Run, p.Generation, p.Attempt)
		} else {
			parts[at] = true
		}
	}
	for _, r := range v.Records {
		if s.vault != nil {
			s.sealed(v, r)
		}
		if r.ID == "hurry" && r.Status == journal.StatusFailed && r.Err.End == nil {
			s.count["timed out call"]++
		}
		if r.Compensates == "" || r.Status != journal.StatusDone {
			continue
		}
		for _, e := range v.Records {
			if e.Key != r.Compensates || e.Status != journal.StatusDone { // a child that failed names no effect: see payAnotherWay
				continue
			}
			for _, id := range strings.Split(s.answer(v, e), "+") {
				if !s.bank.undone[id] {
					s.die("%s of %s is done and says it undid %s, whose effect %s stands: its refund was never sent", r.Key, v.Run, e.Key, id)
				}
			}
		}
	}
	for _, l := range v.Children {
		if !seen[string(l.Run)] {
			seen[string(l.Run)] = true
			s.undid(s.view(string(l.Run)), seen)
		}
	}
}

// stands is what holds of a run that ended done, and of its children that did:
// each effect it has stands, but for those it says it undid.
func (s *story) stands(v journal.View) {
	s.Helper()
	for _, g := range s.stretches(v) {
		undone := map[string]bool{}
		for _, r := range g.Records {
			// the first generation of again goes on when nobody knows about its refund
			if r.Compensates != "" && (r.Status == journal.StatusDone || r.Unknown() && v.Flow == "interact-again" && g.Generation == 1) {
				undone[r.Compensates] = true
			}
		}
		for _, r := range g.Records {
			made := (r.Kind == journal.KindDo || strings.HasPrefix(r.ID, "hold-")) && r.Status == journal.StatusDone && r.Compensates == "" && r.ID != "forward"
			if made && !undone[r.Key] && s.bank.wasUndone(s.answer(v, r)) {
				s.die("%s ended done and holds %s (generation %d), whose effect %s was undone", v.Run, r.Key, g.Generation, s.answer(v, r))
			}
		}
		for _, l := range g.Children {
			if c := s.view(string(l.Run)); c.Status == journal.RunDone && !undone[l.Record] {
				s.stands(c)
			}
		}
	}
}

// finished is what holds of a run that ended done.
func (s *story) finished(v journal.View) {
	s.Helper()
	s.stands(v)
	for _, r := range v.Records {
		if r.ID != "forward" || r.Status != journal.StatusDone {
			continue
		}
		for _, l := range v.Children {
			if c := s.view(string(l.Run)); l.Record == "stoppable"+strings.TrimPrefix(r.Key, r.ID) {
				s.count["stopped child"]++
				if !c.Status.Ended() {
					s.die("the run ended before the child it stopped, which is %s", c.Status)
				}
			}
		}
	}
	for _, r := range v.Records {
		if r.ID != "patience" || r.Status != journal.StatusFailed {
			continue
		}
		open := false
		for _, l := range v.Children {
			if c := s.view(string(l.Run)); l.Record == "impatient"+strings.TrimPrefix(r.Key, r.ID) {
				open = open || !c.Status.Ended() || c.Ended.After(r.Reached)
			}
		}
		if !open {
			s.die("%s timed out, and every child it waited for had ended before it was reached", r.Key)
		}
	}
	var st interactState
	if err := json.Unmarshal(s.open(v, journal.PayloadOutput, v.OutputCodec, v.Output), &st); err != nil {
		s.die("output: %v", err)
	}
	if !slices.IsSorted(st.Seen) || len(slices.Compact(slices.Clone(st.Seen))) != len(st.Seen) {
		s.die("signals taken out of order or twice: %v", st.Seen)
	}
	kept := slices.Clone(st.Seen)
	for _, r := range v.Untaken() {
		var n int
		if r.ID == "n" && json.Unmarshal(s.open(v, journal.PayloadSignal, r.OutputCodec(), r.Output), &n) == nil {
			kept = append(kept, n)
		}
	}
	if !s.dropped && len(kept) != s.sent {
		s.die("%d signals sent, %d taken or kept: %v", s.sent, len(kept), kept)
	}
}
