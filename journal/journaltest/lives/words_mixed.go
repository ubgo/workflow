package lives

import (
	"math/rand"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// What may happen to any order of a mixed life, each between two attempts.
const (
	mixedKeep    = "a mixed order: a reset keeps what is done"
	mixedKeys    = "a mixed order: " + keysChange
	mixedMove    = "a mixed order: an operator moves it to another version"
	mixedRelease = "a mixed order: a release serves it with the next version"
)

var mixedStories = []string{mixedKeep, mixedKeys, mixedMove, mixedRelease, "a call with another input", "a child that paid was cancelled",
	strayInput, strayResult, strayRead, strayMoney}

// everyCall are the kinds of calls that need no order of their own.
var everyCall = []string{
	stepKeyed, stepPriced, stepUnkeyed, stepRun, stepChild, stepCancelled, stepPasses, stepLate, stepOvertime, stepChanged, stepReplaced, stepRenamed,
	stepDrawn, stepReleased, stepParked, stepSpawn, stepLaid,
}

// mixed are the events that come to any order, and not only to one that is made for them. They are
// drawn apart from all else.
type mixed struct {
	r         *rand.Rand
	isNewBody bool // the order is moved, or the release is out
}

// mix gives the order every event that has a group of its own, each by chance.
func (m *wordLife) mix(seed int64) {
	x := &mixed{r: rand.New(rand.NewSource(seed + 5))}
	m.mixed, m.next = x, map[int]int{}
	m.prices = &prices{of: map[int]string{}, sent: map[string]string{}, open: map[string]map[string]bool{}}
	if x.r.Intn(2) == 0 {
		m.codecs = &codecs{m: m, ring: 1, keys: pick(x.r, keysChange, keysMissing), isQuiet: true}
		if x.r.Intn(2) == 0 {
			m.codecs.stray = &stray{r: x.r}
		}
		m.codecs.load()
	}
	if x.r.Intn(2) == 0 {
		m.takeKeys(m.top, x.r)
	}
	m.layout = &layouts{says: map[string]int{}, backs: x.r.Intn(2) == 0, drawn: map[string][]string{}}
	if x.r.Intn(3) == 0 {
		m.fly(x.r)
	}
	m.top.oneGivesBack(false)
}

// fly makes one charge of the order the one that is at work when a release comes.
func (m *wordLife) fly(r *rand.Rand) {
	i := slices.IndexFunc(m.top.steps, func(s wordStep) bool { return s.what == stepKeyed || s.what == stepUnkeyed })
	if m.top.job || i < 0 {
		return
	}
	s := &m.top.steps[i]
	s.what, s.retry, s.backBy, s.backOnce, s.backDone = stepInFlight, true, "", false, true
	m.charging = &chargeInFlight{before: pick(r, allFlying...), after: pick(r, allFlying...), next: pick(r, answers, madeUnheard, neverMade, declines)}
}

// oneGivesBack takes the later refund from a child that waits below a call that is given back itself.
// The order would give the same money back with both, and that is no fault of the library.
func (b *wordBody) oneGivesBack(isBack bool) {
	for ; b != nil; b = b.next {
		for i := range b.steps {
			s := &b.steps[i]
			if s.what == stepParked && isBack {
				s.back = false
			}
			if s.kid != nil {
				s.kid.oneGivesBack(isBack || s.back)
			}
		}
	}
}

// keeps adds to a reset what an operator may ask for besides.
func (x *mixed) keeps(m *wordLife, req *journal.ResetRequest) {
	if x == nil || x.r.Intn(3) > 0 {
		return
	}
	req.KeepDone = true
	m.count[mixedKeep]++
}

// changesBody brings the order another body, once in a life: an operator moves it there and lets it
// go on or resets it, or a release comes that serves it. It reports whether an operator was at it.
func (x *mixed) changesBody(m *wordLife) bool {
	if x == nil || x.isNewBody || m.top.job || x.r.Intn(4) > 0 {
		return false
	}
	x.isNewBody = true
	if m.st.Move == nil || x.r.Intn(2) == 0 {
		m.count[mixedRelease]++
		m.say("a release brings version 2, which serves the order too")
		m.top.version, m.top.upgrades = 2, true
		return false
	}
	m.count[mixedMove]++
	m.say("an operator moves the order to version 2")
	m.moveOn()
	if x.r.Intn(2) == 0 {
		m.resume()
	} else {
		m.reset()
	}
	return true
}
