package journaltest

import (
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// newestFirst are the parts of a run's history, the newest first.
func newestFirst(v journal.View) []journal.Stretch {
	out := []journal.Stretch{{
		Instance:   v.Instance,
		Generation: v.Generation,
		Attempt:    v.Attempt,
		Records:    v.Records,
		Children:   v.Children,
		Declines:   v.Declines,
		BodyKey:    v.BodyKey,
		BodyEnd:    v.BodyEnd,
		BodyKeyed:  v.BodyKeyed,
	}}
	for _, g := range slices.Backward(v.Past) {
		out = append(out, g)
	}
	return out
}

// forget makes the bank forget the key of a charge that a run has saved as done. One
// whose answer was never saved is left alone: when the bank refuses that one later, no
// history can say that the charge is there.
func (s *story) forget() {
	if s.forgetful == nil || s.forgetful.IntN(2) == 0 {
		return
	}
	s.bank.mu.Lock()
	defer s.bank.mu.Unlock()
	var keys []string
	for _, v := range s.withAllBelow(s.view(s.name)) {
		for _, g := range newestFirst(v) {
			keep := func(key string) {
				if len(s.bank.standing(key)) > 0 && !slices.Contains(keys, key) {
					keys = append(keys, key)
				}
			}
			for _, r := range g.Records {
				if r.Kind == journal.KindDo && r.Status == journal.StatusDone {
					keep(sentAs(g, r))
				}
			}
			if g.BodyEnd == journal.BodyDone && g.BodyKeyed {
				keep(g.BodyKey)
			}
		}
	}
	if len(keys) == 0 {
		return
	}
	slices.Sort(keys)
	key := keys[s.forgetful.IntN(len(keys))]
	if s.bank.answers[key] == saidNo { // forgotten and refused already
		return
	}
	delete(s.bank.answers, key)
	s.bank.forgot[key] = true
	s.note("key forgotten", key)
}

// withAllBelow are a run and every run that it or one below it ever called.
func (s *story) withAllBelow(v journal.View) []journal.View {
	out, seen := []journal.View{}, map[journal.RunID]bool{}
	var walk func(v journal.View)
	walk = func(v journal.View) {
		if v.Run == "" || seen[v.Run] {
			return
		}
		seen[v.Run] = true
		out = append(out, v)
		for _, g := range newestFirst(v) {
			for _, l := range g.Children {
				walk(s.view(string(l.Run)))
			}
		}
	}
	walk(v)
	return out
}

// known is what a history says of the calls under one key, against what the bank has.
type known struct {
	done int    // the newest attempt that saved it as done; 0: none
	open int    // the newest attempt whose call got no answer that no later no settles; 0: none
	call string // the call of open
}

// stand reports whether the history can say that the effect stands or may: a later no
// takes back nothing that was done, and one that never read the key settles nothing.
func (k known) stand() bool { return k.done > 0 || k.open > 0 }

// knownOf is what the history of a run says of a key.
func knownOf(v journal.View, instance, key string) (k known) {
	settled := false
	for _, g := range newestFirst(v) {
		if g.Instance != instance {
			continue
		}
		for _, r := range g.Records {
			if sentAs(g, r) != key {
				continue
			}
			if r.Unknown() && !settled && k.open == 0 {
				k.open, k.call = g.Attempt, r.Key
			}
			settled = settled || r.Declined() && r.KeyUse != journal.KeyUnread
			if r.Status == journal.StatusDone && k.done == 0 {
				k.done = g.Attempt
			}
		}
	}
	return k
}

// holdsName reports whether the line has the words as they stand, and not as a part of a
// longer name or number: "card#0" is not in "other-card#0", nor "attempt 1" in "attempt 12".
func holdsName(line, words string) bool {
	inName := func(c byte) bool {
		return c == '-' || c == '_' || '0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
	}
	for from := 0; from+len(words) <= len(line); from++ {
		at := strings.Index(line[from:], words)
		if at < 0 {
			return false
		}
		from += at
		end := from + len(words)
		before := from > 0 && inName(line[from-1]) && inName(words[0])
		after := end < len(line) && inName(line[end]) && inName(words[len(words)-1])
		if !before && !after {
			return true
		}
	}
	return false
}

// untold holds the plan of a reset to the bank before it is made: it is what the plan
// should have said and did not, "" when it said all, or when the reset is refused.
func (s *story) untold(v journal.View, req journal.ResetRequest) string {
	p, err := journal.PlanReset(v, req, s.read)
	if err != nil {
		return ""
	}
	s.bank.mu.Lock()
	defer s.bank.mu.Unlock()
	says := func(words ...string) bool {
		return slices.ContainsFunc(slices.Concat(p.Notes, p.Unknown), func(line string) bool {
			return !slices.ContainsFunc(words, func(w string) bool { return !holdsName(line, w) })
		})
	}
	saysFirst := func(call string) bool { // a line about this call of the run itself, not of a child or a generation
		return slices.ContainsFunc(slices.Concat(p.Notes, p.Unknown), func(line string) bool {
			return strings.HasPrefix(line, call) && holdsName(line[:min(len(line), len(call)+1)], call)
		})
	}
	named := func(call string) bool { // by NextKey, itself or an item of it
		return slices.ContainsFunc(req.NextKey, func(k string) bool { return k == call || strings.HasPrefix(k, call+"/") })
	}
	plan := fmt.Sprintf("the plan of %+v for %s says %q and %q", req, v.Run, p.Notes, p.Unknown)
	for key := range s.bank.made {
		if !strings.HasPrefix(key, v.Instance+"/") || len(s.bank.standing(key)) == 0 {
			continue
		}
		k := knownOf(v, v.Instance, key)
		if k.open > k.done && k.open < v.Attempt && !says(fmt.Sprintf("%s of attempt %d", k.call, k.open)) {
			return fmt.Sprintf("nobody knows what %s of attempt %d did under %s, no later attempt got an answer under that key, and %s", k.call, k.open, key, plan)
		}
	}
	for _, c := range p.Again {
		r := callsNamed(v, c.Key)[0]
		if c.Kind == journal.KindDo && r.Declined() {
			key := v.SentKey(r)
			k := knownOf(v, v.Instance, key)
			if k.done == 0 || len(s.bank.standing(key)) == 0 {
				continue
			}
			s.count["refused after done"]++
			if c.NewKey != key && !named(c.Key) && !says(c.Key, fmt.Sprintf("attempt %d", k.done)) {
				return fmt.Sprintf("%s was done in attempt %d under %s and is sent under %s now, and %s", c.Key, k.done, key, c.NewKey, plan)
			}
		}
		if len(c.Children) == 0 {
			continue
		}
		if key := s.leftBelow(c.Children); key != "" && len(c.DependsOn) > 0 {
			s.count["left with another input"]++
			if !says(c.Key+" with another ", " leaves ") {
				return fmt.Sprintf("%s may start another child, what %s did would stay, and %s", c.Key, key, plan)
			}
		}
		for _, l := range c.Children {
			if missing := s.refusedBelow(s.view(string(l.Run)), req.KeepDone, says); missing != "" && !named(c.Key) {
				return missing + ", and " + plan
			}
		}
	}
	for _, l := range s.startedAgain(v, p) {
		told := func(words ...string) bool { // a call that has another child now left this one behind, so its own line tells of all in it
			return says(words...) || l.left && saysFirst(fmt.Sprintf("%s of attempt %d", l.Record, l.attempt))
		}
		if missing := s.laterGenerationOf(s.view(string(l.Run)), req.KeepDone, told); missing != "" && !named(l.Record) {
			return missing + ", and " + plan
		}
	}
	return ""
}

// olderChild is a child of a run, and the newest attempt that asked for it, whether or not
// it came to start it: a plan names a call once, by that one.
type olderChild struct {
	journal.ChildLink
	attempt int
	left    bool // its call has another key, or another input, since then: only the line of the call tells of it
}

// startedAgain are the children that a run may ask for again after a reset with this
// plan, or left behind there: also those of an older attempt, when the newest one never
// came to their call.
func (s *story) startedAgain(v journal.View, p journal.ResetPlan) []olderChild {
	var out []olderChild
	seen := map[journal.RunID]bool{}
	for _, g := range newestFirst(v) {
		for _, l := range g.Children {
			made := slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == l.Record })
			again := slices.ContainsFunc(p.Again, func(c journal.PlannedCall) bool { return c.Key == l.Record })
			if g.Instance == v.Instance && !seen[l.Run] && (again || !made) {
				seen[l.Run] = true
				kid := s.view(string(l.Run))
				left := kid.Key != "" && kid.Key != journal.WithDecline(l.Identity, v.Declines[l.Identity])
				left = left || strings.Contains(l.Identity, "~call/") && slices.ContainsFunc(v.Children, func(now journal.ChildLink) bool {
					return now.Record == l.Record && now.Identity != l.Identity
				})
				asked := g.Attempt
				for _, o := range newestFirst(v) {
					if slices.ContainsFunc(o.Records, func(r journal.Record) bool { return r.Key == l.Record && sentAs(o, r) == kid.Key }) {
						asked = max(asked, o.Attempt)
					}
				}
				out = append(out, olderChild{l, asked, left})
			}
		}
	}
	return out
}

// leftBelow is the key of an effect that stands and that the history of one of these
// children, or of a run below it, knows of; "" for none (the bank is locked).
func (s *story) leftBelow(children []journal.ChildLink) string {
	for _, l := range children {
		for _, v := range s.withAllBelow(s.view(string(l.Run))) {
			for _, g := range newestFirst(v) {
				for _, r := range g.Records {
					if key := sentAs(g, r); len(s.bank.standing(key)) > 0 && knownOf(v, g.Instance, key).stand() {
						return key
					}
				}
			}
		}
	}
	return ""
}

// laterGenerationOf says which charge of a later generation of a child that starts again
// the plan does not name, "" for none: that generation may come with another input, and
// then the charge stays beside a new one (the bank is locked).
func (s *story) laterGenerationOf(v journal.View, keepDone bool, says func(...string) bool) string {
	if v.Run == "" || keepDone && v.Status == journal.RunDone {
		return ""
	}
	seen := map[string]bool{} // by key: after a reset of the child itself its last attempt may be empty
	for _, g := range newestFirst(v) {
		for _, r := range g.Records {
			key := sentAs(g, r)
			if g.Generation == 1 || seen[key] || r.Kind != journal.KindDo || r.Compensates != "" {
				continue
			}
			if len(s.bank.standing(key)) == 0 || !knownOf(v, g.Instance, key).stand() {
				continue
			}
			seen[key] = true
			s.count["charge of a later generation"]++
			if !says(fmt.Sprintf("g%d/%s", g.Generation, r.Key)) && !says(r.Key, fmt.Sprintf("generation %d", g.Generation)) {
				return fmt.Sprintf("%s of generation %d of child %s stands under %s", r.Key, g.Generation, v.Run, key)
			}
			for _, id := range s.bank.standing(key) {
				if strings.HasSuffix(s.bank.effects[id], renewal) {
					s.mayRenew = append(s.mayRenew, id)
				}
			}
		}
	}
	return ""
}

// refusedBelow says which call of a child that starts again was done under a key that got
// a no later, when the plan does not name it; "" for none (the bank is locked).
func (s *story) refusedBelow(v journal.View, keepDone bool, says func(...string) bool) string {
	if v.Run == "" || !v.Status.Stopped() || keepDone && v.Status == journal.RunDone {
		return ""
	}
	seen := map[string]bool{}
	for _, g := range newestFirst(v) {
		if seen[g.Instance] { // of each generation the last attempt
			continue
		}
		seen[g.Instance] = true
		for _, r := range g.Records {
			key := sentAs(g, r)
			k := knownOf(v, g.Instance, key)
			if r.Kind != journal.KindDo || !r.Declined() || k.done == 0 || len(s.bank.standing(key)) == 0 {
				continue
			}
			s.count["refused after done"]++
			if !says(r.Key, fmt.Sprintf("attempt %d", k.done)) {
				return fmt.Sprintf("%s of child %s was done in attempt %d under %s, which got a no later", r.Key, v.Run, k.done, key)
			}
		}
		for _, l := range g.Children {
			if missing := s.refusedBelow(s.view(string(l.Run)), keepDone, says); missing != "" {
				return missing
			}
		}
	}
	return ""
}
