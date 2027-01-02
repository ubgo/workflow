package lives

import (
	"context"
	"errors"

	"github.com/ubgo/workflow"
)

// flying is what a release has behind a charge.
type flying struct {
	keyed    bool
	promise  string // promiseReads or promiseNothing: it moves no money
	byOption bool   // the call says that it only reads, and not the action
}

func (f flying) String() string {
	d := drawn{keyed: f.keyed, promise: f.promise}
	if f.byOption {
		return d.String() + " by an option"
	}
	return d.String()
}

var allFlying = []flying{
	{keyed: true},
	{},
	{keyed: true, promise: promiseReads},
	{promise: promiseNothing},
	{keyed: true, promise: promiseReads, byOption: true},
}

// chargeInFlight is a charge that a release changes between the two tries of the first attempt:
// the process of the old release ends then, or the next try is that of the new one.
type chargeInFlight struct {
	before, after flying
	next          int  // what the first try of the new release hears
	upgrades      bool // the new release is version 2 of the flow, and serves the runs of version 1
	isOut         bool // the new release runs
}

// changeInFlight makes the order one charge, and names what the two releases have behind it,
// what each try hears, and whether the release is a new version of the flow.
func (m *wordLife) changeInFlight(seed int64) {
	n := len(allFlying)
	draw := seedDraw(spread(seed, int64(n*n*2*4*2*2*2)))
	m.isScripted = true
	m.charging = &chargeInFlight{before: allFlying[draw(n)], after: allFlying[draw(n)]}
	m.next = map[int]int{1: []int{madeUnheard, neverMade}[draw(2)]}
	m.charging.next = []int{answers, madeUnheard, neverMade, declines}[draw(4)]
	m.next[2] = []int{answers, declines}[draw(2)]
	m.charging.upgrades = draw(2) == 1
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	b.steps[0].goesOn, b.steps[0].back = false, draw(2) == 1
	if m.charging.next == answers && !m.charging.upgrades { // the first attempt has to fail, or there is no second
		b.failsUntil(2)
	}
}

// chargeNow makes the call with what the release of now has behind it.
func (m *wordLife) chargeNow(ctx workflow.Ctx, at place, s wordStep, opts []workflow.CallOption) (string, error) {
	f, path := m.charging, at.at(s.id)
	now := f.before
	if f.isOut {
		now = f.after
	}
	act := bankAct{name: s.what, promise: now.promise}
	if now.byOption {
		act.promise, opts = "", append(opts, workflow.ReadOnly())
	}
	act.provider = provider{now.keyed, func(ctx context.Context, _ string) (string, error) {
		m.say("  %s: %v", path, now)
		key := ""
		if now.keyed {
			key = callKey(ctx)
		}
		var id string
		var err error
		if now.promise != "" {
			err = m.look(at)
		} else {
			id, err = m.ask(charge{path: path, run: at.run, what: s.what, desk: s.id, key: key, gen: at.gen, try: at.attempt})
		}
		if f.isOut {
			return id, err
		}
		m.release(path)
		if m.process != nil {
			m.process.kill()
			return id, err
		}
		if now.promise == "" { // whatever the bank said, the call hears nothing of it
			for _, c := range m.standing(path) {
				c.told = false
			}
			m.lose(path, key)
		}
		return "", errors.Join(errLost, err)
	}}
	return workflow.Do(ctx, s.id, act, "", opts...)
}

// look is what a try that moves no money hears.
func (m *wordLife) look(at place) error {
	told, isNamed := m.next[at.attempt]
	if !isNamed || at.gen > 1 {
		told = pick(m.r, answers, neverMade, declines)
	} else {
		delete(m.next, at.attempt)
	}
	switch told {
	case answers:
		return nil
	case declines:
		return errNo
	}
	return errLost
}

// release brings the new release, while the call at the path is open.
func (m *wordLife) release(path string) {
	f := m.charging
	f.isOut = true
	m.next[1] = f.next
	m.count["a release came while a charge was at work"]++
	m.say("  a release comes: %v, and then %v", f.before, f.after)
	if f.before != f.after {
		m.doubt(path, "a charge that changed at work")
	}
	if f.upgrades {
		m.top.version, m.top.upgrades = 2, true
	}
}

// isOfNewVersion reports whether the body has to make the charge that only runs of version 2
// have. The body of version 2 serves the runs of version 1 too, and keeps their way.
func (m *wordLife) isOfNewVersion(ctx workflow.Ctx, b *wordBody) bool {
	if !b.upgrades || workflow.Info(ctx).Version < 2 {
		return false
	}
	m.count["a run or a generation of the new version"]++
	return true
}
