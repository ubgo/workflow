package lives

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What the first try of an attempt may come to besides an answer of the bank.
const (
	isUnsaved  = "its answer cannot be saved" // the money moved
	isLate     = "its time is over"           // the action works on, and the money moves after it
	notYet     = "not yet"                    // a Snooze before anything was done
	isPending  = "it is pending"              // a Snooze after the money moved
	askLater   = "ask later"                  // a RetryAfter, and nothing was done
	askedInAll = 2                            // the tries of a call whose first one ends with one of the last three
)

var scriptStories = []string{
	"a first try: " + isUnsaved, "a first try: " + isLate, "a first try: " + notYet, "a first try: " + isPending, "a first try: " + askLater,
	"money moved after its call was over",
}

// script is what an attempt has behind its call: how the first try ends, "" when it is the
// bank's answer alone, and what the bank says to the last one.
type script struct {
	keyed bool
	first string
	made  bool // with askLater: the money moved
	last  int
}

// allScripts are all that there are of one attempt.
func allScripts() (out []script) {
	for _, keyed := range []bool{true, false} {
		for _, x := range []int{answers, madeUnheard, neverMade, declines} {
			out = append(out, script{keyed: keyed, last: x})
		}
		out = append(out, script{keyed: keyed, first: isUnsaved}, script{keyed: keyed, first: isLate})
		for _, x := range []int{answers, declines} {
			out = append(out,
				script{keyed: keyed, first: notYet, last: x},
				script{keyed: keyed, first: isPending, last: x},
				script{keyed: keyed, first: askLater, last: x},
				script{keyed: keyed, first: askLater, made: true, last: x},
			)
		}
	}
	return out
}

// scripts are what a life of them knows besides.
type scripts struct {
	of       map[int]script // by attempt
	tries    map[string]int // how many an attempt made of a call
	declined map[string]bool
	late     []charge // what the bank will still get, of actions that work on
}

// scriptedAttempts makes the order one call, whose first two attempts are the pair of scripts
// that the seed names. Each pair comes twice, once with the call given back. That
// makes 1568 orders: the lives without a death meet all, those with deaths nearly two of three.
func (m *wordLife) scriptedAttempts(seed int64) {
	all := allScripts()
	n := int64(len(all))
	m.isScripted = true
	seed = spread(seed, 2*n*n)
	m.scripts = &scripts{of: map[int]script{1: all[seed%n], 2: all[seed/n%n]}, tries: map[string]int{}, declined: map[string]bool{}}
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	b.steps[0].goesOn, b.steps[0].back = false, seed/(n*n)%2 == 1
	if first := m.scripts.of[1]; first.last == answers && first.first != isUnsaved && first.first != isLate { // it has to fail, or there is no second
		b.failsUntil(2)
	}
}

// kept is the answer of the bank as the flow gets it. One that starts with unkept cannot be saved.
type kept string

const unkept = "unkept "

var errUnkept = errors.New("the receipt has a picture in it")

func (k kept) MarshalJSON() ([]byte, error) {
	if strings.HasPrefix(string(k), unkept) {
		return nil, errUnkept
	}
	return json.Marshal(string(k))
}

// scriptedAct is a charge whose result may not be one that can be saved.
type scriptedAct struct {
	name  string
	keyed bool
	run   func(context.Context) (kept, error)
}

func (a scriptedAct) Name() string                                    { return a.name }
func (a scriptedAct) Keyed() bool                                     { return a.keyed }
func (a scriptedAct) Run(ctx context.Context, _ string) (kept, error) { return a.run(ctx) }

// scriptedCall makes the call as the attempt has it.
func (m *wordLife) scriptedCall(ctx workflow.Ctx, at place, s wordStep) (string, error) {
	attempt, path := m.madeIn(at, s.id), at.at(s.id)
	x, ok := m.scripts.of[attempt]
	if !ok {
		x = pick(m.r, allScripts()...)
		m.scripts.of[attempt] = x
	}
	for i := 1; i < attempt; i++ {
		if was, ok := m.scripts.of[i]; ok && was.keyed != x.keyed { // undo cannot count what a call did that has a key in some tries only
			m.doubt(path, "an action that changed")
		}
	}
	if at.gen > 1 { // the bank is told what to say in the first generation alone
		x.first = ""
	}
	c := charge{path: path, run: at.run, what: s.what, desk: s.id, gen: at.gen, try: at.attempt}
	var opts []workflow.CallOption
	late := make(chan string, 1) // the key of the request that is still on its way
	isOver := m.hasEnded(at, s.id)
	switch x.first {
	case askLater:
		opts = append(opts, workflow.Retry(workflow.RetryPolicy{Attempts: askedInAll, Initial: time.Nanosecond}))
	case isLate:
		opts = append(opts, workflow.Timeout(time.Millisecond))
	}
	id, err := workflow.Do(ctx, s.id, scriptedAct{s.what, x.keyed, func(ctx context.Context) (kept, error) {
		c := c
		if x.keyed {
			c.key = callKey(ctx)
		}
		if x.first == isLate { // it touches nothing here: the body goes on beside it
			late <- c.key
			<-ctx.Done()
			return "", ctx.Err()
		}
		try := drawID(at, s.id, attempt)
		m.scripts.tries[try]++
		if x.first == "" || m.scripts.tries[try] > 1 && x.first != isUnsaved {
			return m.askScripted(c, x.last)
		}
		m.count["a first try: "+x.first]++
		m.say("  %s %s: %s", s.what, path, x.first)
		return m.firstTry(c, x)
	}}, "", opts...)
	if x.first == isLate && !isOver && errors.Is(err, workflow.ErrTimeout) {
		m.count["a first try: "+isLate]++
		select {
		case c.key = <-late: // the action may begin only after its time is over
		case <-time.After(time.Minute):
			m.Fatal("setting: an action whose time was over never began", m.log)
		}
		m.say("  %s %s: %s, and the action works on", s.what, path, isLate)
		m.doubtUntil(path, isLate, c.key)
		m.lost[path] = true
		m.scripts.late = append(m.scripts.late, c)
		if s.back || m.r.Intn(2) == 0 { // a refund sent before the charge comes would find nothing
			m.landLate()
		}
	}
	// Who died in the call says nothing. The pass after it makes the call again, with a key or
	// without, and hears the same.
	if x.first == isUnsaved && attempt == at.attempt && !errors.Is(err, workflow.ErrUnsaved) && !errors.Is(err, errDied) {
		m.lie("a call whose answer cannot be saved does not say so", "%s, with a key %v, in attempt %d: %v", path, x.keyed, attempt, err)
	}
	return string(id), err
}

// hasEnded reports whether a pass before this one saved the end of the call: then its action
// does not run again.
func (m *wordLife) hasEnded(at place, call string) bool {
	v, err := m.read(at.run)
	if err != nil {
		m.Fatal(err, m.log)
	}
	return slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == call+"#0" && r.Finished() })
}

// askScripted asks the bank, which says what it is told to.
func (m *wordLife) askScripted(c charge, says int) (kept, error) {
	m.next = map[int]int{c.try: says}
	id, err := m.ask(c)
	m.next = nil
	if errors.Is(err, errNo) && c.key != "" {
		m.scripts.declined[c.key] = true
	}
	return kept(id), err
}

// firstTry is a try that ends with no answer of the bank.
func (m *wordLife) firstTry(c charge, x script) (kept, error) {
	switch {
	case x.first == notYet:
		if c.key == "" { // nobody but the action knows that it did nothing
			m.doubt(c.path, "a snooze")
		}
		return "", workflow.Snooze(time.Nanosecond)
	case x.first == askLater && !x.made:
		_, err := m.askScripted(c, neverMade)
		return "", workflow.RetryAfter(time.Nanosecond, err)
	}
	_, err := m.askScripted(c, madeUnheard) // the flow never hears which charge it was
	switch x.first {
	case isPending:
		return "", workflow.Snooze(time.Nanosecond)
	case askLater:
		return "", workflow.RetryAfter(time.Nanosecond, err)
	}
	return unkept, nil
}

// landLate lets the bank get what is still on its way. A request whose key it has refused, or
// has charged for already, moves nothing.
func (m *wordLife) landLate() {
	if m.scripts == nil {
		return
	}
	for _, c := range m.scripts.late {
		n := slices.IndexFunc(m.charges, func(o *charge) bool { return c.key != "" && o.key == c.key })
		if n >= 0 {
			m.charges[n].try = c.try // this attempt asked for it too, and its refund is of it
		}
		if n >= 0 || m.scripts.declined[c.key] {
			m.say("  %s %s: the late request comes, and the bank knows its key", c.what, c.path)
			continue
		}
		m.count["money moved after its call was over"]++
		_, _ = m.askScripted(c, madeUnheard)
	}
	m.scripts.late = nil
}
