package workflowtest

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// The story of a charge that is given back and stands again: its refund is
// done, the customer pays another way (by phone, say), and the operator resets
// with KeepCompensated. If the run then fails again, its refund gives back that
// second payment, so it must reach the bank as a new request: the answer to the
// first refund is about money that went back long ago.

// InteractOpenEnv lets this story run into the three faults of the library that
// it found and that are open (kept_faults_test.go shows each by itself). Without
// it the operator goes round them, and only them, and counts each time:
//
//   - a second reset forgets what the first one was told about an effect of a
//     child ("answer forgotten");
//   - one refund of an effect is done and nobody knows about another, asked for
//     under another key ("not told: another refund unknown");
//   - a call was saved again under a new key, and its new child never started:
//     the plan takes the old child for it ("not told: a child that was replaced").
const InteractOpenEnv = "WORKFLOWTEST_INTERACT_OPEN_FAULTS"

var tellOpenFaults = os.Getenv(InteractOpenEnv) != ""

// outside are the payments a customer made another way. Each is an effect of
// its own at the bank, for the same request as the refunded one whose place it
// takes: the refunded one stays undone, whatever anybody says of it.
type outside struct {
	instead map[string]string // a refunded effect: the payment in its place
	how     map[string]string // a payment: what the reset did with the effect
	told    map[string]int    // the stories that went on, counted once each
	trouble bool              // the next charge or receipt fails for good: the saga refunds again
}

func newOutside() outside {
	return outside{instead: map[string]string{}, how: map[string]string{}, told: map[string]int{}}
}

// now is the payment that stands for an effect, or stood last (the bank is
// locked, here and below).
func (b *bank) now(id string) string {
	for b.outside.instead[id] != "" {
		id = b.outside.instead[id]
	}
	return id
}

// gone reports whether an effect was undone, and nothing was paid in its place
// since.
func (b *bank) gone(id string) bool { return b.undone[b.now(id)] }

// repaid reports whether a payment made another way stands for an effect.
func (b *bank) repaid(id string) bool { return b.now(id) != id && !b.gone(id) }

// payOutside records that the customer paid a refunded effect another way.
func (b *bank) payOutside(id, how string) {
	id = b.now(id)
	p := fmt.Sprintf("p%d", len(b.effects)+len(b.undone)+1)
	b.effects[p] = b.effects[id]
	b.outside.instead[id], b.outside.how[p] = p, how
	b.outside.told["paid another way, "+how]++
}

// inTrouble reports, once, that what is asked now fails for good.
func (b *bank) inTrouble() bool {
	was := b.outside.trouble
	b.outside.trouble = false
	return was
}

// failsAgain runs the flow right after the story began, when something is to
// fail in it: its saga then refunds what was paid another way.
func (s *story) failsAgain() bool {
	s.bank.mu.Lock()
	begun := s.bank.outside.trouble && s.payments < len(s.bank.outside.how)
	s.payments = len(s.bank.outside.how)
	s.bank.mu.Unlock()
	if begun {
		s.drive(0)
	}
	return begun
}

// giveBack undoes an effect for a refund that reached the bank.
func (b *bank) giveBack(id string, byOrder bool) {
	if how := b.outside.how[id]; how != "" && !b.undone[id] {
		b.outside.told["refunded again, "+how]++
		if byOrder {
			b.outside.told["refunded again by order"]++
		} else {
			b.outside.told["refunded again by charge"]++
		}
	}
	b.undone[id] = true
}

// refunded is an effect that a finished compensation undid, as an operator
// finds it in the run or in a child of it.
type refunded struct {
	name string        // as KeepCompensated takes it
	call string        // the call of the run that is or holds it
	ids  []string      // the effects at the bank
	run  journal.RunID // the child that holds it, "" for the run itself
	n    int           // that child's attempt
	told journal.RunID // the run whose reset was told that it stands
	// unsure says that nobody knows about another refund of it, one that was
	// asked for before under another key.
	unsure bool
}

// undoneState reports whether a finished compensation undid an effect, and
// whether nobody knows about another one.
func undoneState(v journal.View, e journal.Record) (done, unsure bool) {
	last := map[string]journal.Undone{} // by request: a newer outcome replaces an older one
	for _, m := range e.Compensation {
		last[m.Request] = m.Outcome
	}
	for _, c := range v.Records {
		if c.Compensates != e.Key {
			continue
		}
		switch req := cmp.Or(c.Request, c.Key); {
		case c.Status == journal.StatusDone:
			last[req] = journal.UndoneDone
		case c.Unknown() && last[req] != journal.UndoneDone:
			last[req] = journal.UndoneUnknown
		case !c.Unknown() && last[req] == journal.UndoneUnknown:
			delete(last, req)
		}
	}
	for _, o := range last {
		done, unsure = done || o == journal.UndoneDone, unsure || o == journal.UndoneUnknown
	}
	return done, unsure
}

// refundedIn are the refunded effects of a run and of its children, at any
// depth, that a reset can say something about: those of an ended generation
// have their new key already.
func (s *story) refundedIn(v journal.View) []refunded {
	var out []refunded
	for _, r := range v.Records {
		if done, unsure := undoneState(v, r); done && r.Output != nil {
			out = append(out, refunded{name: r.Key, call: r.Key, ids: strings.Split(s.answer(v, r), "+"), unsure: unsure})
		}
		if r.Kind != journal.KindCall && r.Kind != journal.KindSpawn {
			continue
		}
		latest := map[string]bool{}            // of the children of one request only the newest runs again
		for _, l := range s.childrenOf(v, r) { // the newest first
			if latest[l.Identity] {
				continue
			}
			latest[l.Identity] = true
			at := r.Key + "/"
			if r.Kind == journal.KindSpawn {
				at += itemName(l) + "/"
			}
			c := s.view(string(l.Run))
			if c.Key != journal.WithDecline(l.Identity, v.Declines[l.Identity]) && !slices.Contains(v.Children, l) && !tellOpenFaults { // the call was made again under a new key and its process died before it started the new child
				s.count["not told: a child that was replaced"]++
				continue
			}
			if c.Generation > 1 {
				at += fmt.Sprintf("g%d/", c.Generation)
			}
			for _, x := range s.refundedIn(c) {
				if x.run == "" {
					x.run, x.n = l.Run, c.Attempt
				}
				x.name, x.call = at+x.name, r.Key
				out = append(out, x)
			}
		}
	}
	return out
}

// keptStory is what one reset does with the refunded effects it finds.
type keptStory struct {
	all   []refunded
	names []string // what the operator says stands
}

// paysAgain begins the story, now and then: the customer paid a refunded effect
// another way, so the operator says that it stands. What was paid so before,
// and what no child has heard of yet, is said again at every reset.
func (s *story) paysAgain(v journal.View, req *journal.ResetRequest) keptStory {
	k := keptStory{all: s.refundedIn(v)}
	s.bank.mu.Lock()
	defer s.bank.mu.Unlock()
	begin := len(req.NextKey) == 0 && s.kept.IntN(3) == 0
	for _, x := range k.all {
		again := begin && s.kept.IntN(2) == 0
		if again && x.unsure && !tellOpenFaults {
			s.count["not told: another refund unknown"]++
			again = false
		}
		if again || !slices.ContainsFunc(x.ids, s.bank.gone) {
			k.names = append(k.names, x.name)
		}
	}
	if len(k.names) > 0 {
		req.KeepCompensated = append(slices.Clone(req.KeepCompensated), k.names...)
	}
	return k
}

var keepsNothing = regexp.MustCompile(`KeepCompensated names "([^"]+)", which no compensation`)

// unsay takes back what the operator said stands where the plan has no use for
// it: the call of that child does not run again, or makes a new one.
func (k keptStory) unsay(refusal error, req *journal.ResetRequest) bool {
	m := keepsNothing.FindStringSubmatch(fmt.Sprint(refusal))
	if m == nil || !slices.Contains(k.names, m[1]) {
		return false
	}
	*req = without(*req, func(name string) bool { return name == m[1] })
	return true
}

// without is a request that does not keep some effects.
func without(req journal.ResetRequest, drop func(name string) bool) journal.ResetRequest {
	req.KeepCompensated = slices.DeleteFunc(slices.Clone(req.KeepCompensated), drop)
	if len(req.KeepCompensated) == 0 {
		req.KeepCompensated = nil
	}
	return req
}

// paid tells the bank what a reset of v that was accepted rests on: what it
// keeps was paid another way. A payment for an effect that runs again and that
// the reset could not keep is given back by hand, or the customer pays twice.
func (s *story) paid(v journal.View, req journal.ResetRequest, k keptStory) {
	stays := map[string]bool{}
	for _, r := range s.view(string(v.Run)).Records {
		stays[r.Key] = true
	}
	attempt := map[journal.RunID]int{}
	for id := range s.unheard {
		attempt[s.unheard[id].run] = s.view(string(s.unheard[id].run)).Attempt
	}
	s.bank.mu.Lock()
	defer s.bank.mu.Unlock()
	kept := map[string]bool{}
	s.forgotten(v.Run, k, attempt)
	for _, x := range k.all {
		if !slices.Contains(req.KeepCompensated, x.name) {
			continue
		}
		how := "moved"
		if x.run != "" {
			how = "in a child"
		} else if stays[x.call] {
			how = "kept"
		}
		for _, id := range x.ids {
			kept[id] = true
			if x.run != "" {
				x.told = v.Run
				s.unheard[id] = x
			}
			if s.bank.gone(id) {
				s.bank.payOutside(id, how)
				s.note("paid another way", id+", "+x.name+" "+how)
				s.bank.outside.trouble = s.bank.chaos && s.kept.IntN(3) > 0
			}
		}
	}
	for _, x := range k.all {
		for _, id := range x.ids {
			if !stays[x.call] && !kept[id] && s.bank.repaid(id) {
				s.bank.undone[s.bank.now(id)] = true
				s.note("paid back by hand", id+", "+x.name)
			}
		}
	}
}

// forgotten gives back what was paid in place of a child's effect where the
// child never heard of it: a second reset, before the child started again,
// drops what the first one passed down, shows nothing of it and takes no name
// for it, so the child makes the effect again under a new key. That is a fault
// of the library, shown by TestKeptAnswerOutlivesASecondReset; without this the
// story ends in "2 live effects".
func (s *story) forgotten(run journal.RunID, k keptStory, attempt map[journal.RunID]int) {
	for id, x := range s.unheard {
		if attempt[x.run] != x.n {
			delete(s.unheard, id)
			continue
		}
		if x.told != run || slices.ContainsFunc(k.all, func(y refunded) bool { return slices.Contains(y.ids, id) }) {
			continue
		}
		delete(s.unheard, id)
		if s.bank.repaid(id) && !tellOpenFaults {
			s.bank.undone[s.bank.now(id)] = true
			s.note("answer forgotten", id+", "+x.name)
		}
	}
}

// refundSent holds a compensation that is done to the bank: the effect was
// undone when the record was first seen. A payment made since does not make an
// old record wrong; a new record must have undone that payment (the bank is
// locked).
func (s *story) refundSent(v journal.View, r journal.Record, id string) bool {
	seen := fmt.Sprintf("%s %d %s", v.Run, r.Seq, id)
	if s.bank.gone(id) {
		s.proved[seen] = true
		return true
	}
	return s.proved[seen] && s.bank.repaid(id)
}

// paidOnce holds a run that ended done on a payment made another way: that one
// stands, and no other one of the same request but for those an operator asked
// for.
func (s *story) paidOnce(v journal.View, r journal.Record) {
	s.Helper()
	s.bank.mu.Lock()
	defer s.bank.mu.Unlock()
	id, _, _ := strings.Cut(s.answer(v, r), "+")
	if !s.bank.repaid(id) {
		return
	}
	req, live := s.bank.effects[id], 0
	for e, of := range s.bank.effects {
		if of == req && !s.bank.undone[e] {
			live++
		}
	}
	if live > 1+s.bank.extra[req] {
		s.die("%s ended done and holds %s, paid another way: %d payments of %q stand", v.Run, r.Key, live, req)
	}
	s.count["paid another way, and done"]++
}

// newKept is the source of this story's choices, apart from the others' so
// that a seed without it tells what it told before.
func newKept(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 4)) }
