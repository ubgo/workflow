package lives

import (
	"errors"
	"math/rand"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Where the codec of a mixed order fails: at whatever payload the count comes to.
const (
	strayInput  = "a mixed order: the codec fails at an input"
	strayResult = "a mixed order: the codec fails at a result"
	strayRead   = "a mixed order: the codec fails at a payload that is read"
	strayMoney  = "a mixed order: the codec fails at the answer of the bank"
)

// stray lets a payload of any call of an attempt fail, and not only one of a call that is made for
// it. It counts payloads, and never time.
type stray struct {
	r       *rand.Rand
	attempt int   // the one that it was drawn for
	left    int   // the payloads until the one that fails, 0 for none
	times   int   // how often that one fails
	why     error // what it fails with
}

// mayStop reports whether the codec may have ended an attempt before the order came to its last call.
func (c *codecs) mayStop() bool { return c != nil && c.stray != nil }

// begins draws what fails in this attempt: nothing, in half of them.
func (s *stray) begins(attempt int) {
	if s == nil || attempt == s.attempt {
		return
	}
	s.attempt, s.left = attempt, 0
	if s.r.Intn(2) == 0 {
		return
	}
	s.left, s.times = 1+s.r.Intn(16), 1+s.r.Intn(2)
	s.why = pick[error](s.r, away{}, &journal.MissingKeyError{Need: journal.NeedCodec("another")}, errRefused, workflow.Permanent(errRefused))
}

// fails is the error of the codec for a payload, nil when it works.
func (s *stray) fails(m *wordLife, info journal.CodecInfo, seals bool) error {
	if s == nil {
		return nil
	}
	isInput, said := info.Payload == journal.PayloadInput, m.unsealed
	if seals {
		m.unsealed = ""
	}
	if s.left == 0 {
		return nil
	}
	if s.left > 1 {
		s.left--
		return nil
	}
	isForGood := errors.Is(s.why, errRefused)
	if !seals && isForGood { // the order would stop there until somebody mends it: a group of its own plays that
		return nil
	}
	if s.times--; s.times == 0 || isForGood {
		s.left = 0
	}
	story := strayResult
	switch {
	case !seals:
		story = strayRead
	case isInput:
		story = strayInput
	case said == saidCharge:
		story = strayMoney
		m.unheard()
	case said == saidRefund:
		story = strayMoney
		m.unheardRefund()
	}
	if m.refunding != "" && seals && (isForGood || !isInput) { // the history has a refund that did not end well
		m.doubt(m.refunding, "a refund that the codec stopped")
	}
	m.count[story]++
	m.say("  the codec fails at the %s of %q of run %s: %v", info.Payload, info.Key, info.Run, s.why)
	return s.why
}
