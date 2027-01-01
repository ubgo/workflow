package lives

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/ubgo/workflow"
)

// failsBefore is a try that reads its key and fails before it sent anything.
const failsBefore = -1

const failedBefore = "a try that failed before it sent anything"

var errSettings = errors.New("the settings did not load")

// callTries is what the seed names of the tries of one call.
type callTries struct {
	keyed bool
	made  map[string]int // by drawID: how many there were, over the passes of the body
	first []int          // what the tries of the first attempt come to, one after the other
	next  []int          // the same of the second attempt, of which the seed names one try
}

// allTries are all that one to three tries may come to: one that gets an answer is the last.
func allTries() (out [][]int) {
	open, ends := []int{madeUnheard, neverMade, failsBefore}, []int{answers, declines}
	for _, x := range ends {
		out = append(out, []int{x})
	}
	for _, first := range open {
		for _, x := range ends {
			out = append(out, []int{first, x})
		}
		for _, second := range open {
			for _, third := range slices.Concat(open, ends) {
				out = append(out, []int{first, second, third})
			}
		}
	}
	return out
}

// tryThrice makes the order one call that has three tries. The seeds go through all that the
// tries come to, with a key and without, given back or not, and through what the next attempt
// hears first.
func (m *wordLife) tryThrice(seed int64) {
	all, next := allTries(), []int{answers, madeUnheard, neverMade, failsBefore, declines}
	draw := seedDraw(spread(seed, int64(len(all)*2*2*len(next))))
	m.isScripted = true
	m.tries = &callTries{made: map[string]int{}, first: slices.Clone(all[draw(len(all))]), keyed: draw(2) == 0, next: []int{next[draw(len(next))]}}
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	s := &b.steps[0]
	s.goesOn, s.back, s.backBy, s.backOnce, s.backDone = false, draw(2) == 1, "", false, false
	if m.tries.first[len(m.tries.first)-1] == answers { // the first attempt has to fail, or there is no second
		b.failsUntil(2)
	}
}

// says is what the try that begins now comes to. A try that a death added has no script.
func (t *callTries) says(m *wordLife, at place) int {
	script := map[int]*[]int{1: &t.first, 2: &t.next}[at.attempt]
	if at.gen > 1 || script == nil || len(*script) == 0 {
		return pick(m.r, answers, madeUnheard, neverMade, failsBefore, declines)
	}
	x := (*script)[0]
	*script = (*script)[1:]
	return x
}

// callThrice is the call.
func (m *wordLife) callThrice(ctx workflow.Ctx, at place, s wordStep) (string, error) {
	path, call := at.at(s.id), drawID(at, s.id, at.attempt)
	act := bankAct{name: s.what, provider: provider{m.tries.keyed, func(ctx context.Context, _ string) (string, error) {
		c := charge{path: path, run: at.run, what: s.what, desk: s.id, gen: at.gen, try: at.attempt}
		if m.tries.keyed {
			c.key = callKey(ctx)
		}
		if m.tries.made[call]++; m.tries.made[call] == 3 {
			m.count["a third try"]++
		}
		x := m.tries.says(m, at)
		if x == failsBefore {
			m.say("  %s %s: fails before it sent anything", s.what, path)
			m.doubtUntil(path, failedBefore, c.key)
			return "", errSettings
		}
		return m.askNow(c, x)
	}}}
	return workflow.Do(ctx, s.id, act, "", threeTries())
}

func threeTries() workflow.RetryOption { return workflow.Retry(threePolicy) }

var threePolicy = workflow.RetryPolicy{Attempts: 3, Initial: time.Nanosecond}

// askNow asks the bank, which says x to this request.
func (m *wordLife) askNow(c charge, x int) (string, error) {
	if c.gen == 1 {
		m.next = map[int]int{c.try: x}
	}
	id, err := m.ask(c)
	m.next = nil
	return id, err
}

// How a try of the body of a plain job goes: its two parts hear something, or its end is not
// the one that was wanted.
type jobTry struct {
	first, second int
	fails         bool // after both parts
}

func allJobTries() (out []jobTry) {
	for _, x := range []int{madeUnheard, neverMade, declines} {
		out = append(out, jobTry{first: x}, jobTry{second: x})
	}
	return append(out, jobTry{fails: true})
}

// jobTries is what the seed names of a plain job whose body is tried again.
type jobTries struct {
	path string
	left []jobTry
	now  jobTry
}

// tryJob makes a plain job of two parts that is tried three times, as the order itself or as its
// child. Every pair of the first two tries is met by every third one, or by one that ends well.
// A no is for good, so nothing follows it.
func (m *wordLife) tryJob(seed int64) {
	all := allJobTries()
	last := append(allJobTries(), jobTry{})
	orders := int64(len(all) * len(all) * len(last) * 2)
	draw := seedDraw(spread(seed, orders))
	m.isScripted = true
	m.jobTries = &jobTries{left: []jobTry{all[draw(len(all))], all[draw(len(all))], last[draw(len(last))]}}
	part := func(id string) wordStep { return wordStep{id: id, what: partOfJob} }
	job := &wordBody{job: true, tries: true, end: "done", steps: []wordStep{part("p1"), part("p2")}}
	if draw(2) == 1 {
		m.top = job
		return
	}
	s := &m.top.steps[0]
	m.jobTries.path = s.id
	job.name = "flow-" + s.id
	s.what, s.kid, s.backBy, s.goesOn = stepChild, job, "", false
	m.top.steps, m.top.job, m.top.end = m.top.steps[:1], false, "no"
	// In every other one a job that ends well is followed by another generation. The next round
	// through the orders swaps the two.
	if (seed+seed/orders)%2 == 0 {
		m.top.next = nil
	}
}

// begins is the next try of the body.
func (t *jobTries) begins(m *wordLife, at place) {
	if t == nil || at.path != t.path {
		return
	}
	m.count["a try of a job"]++
	if len(t.left) == 0 {
		all := append(allJobTries(), jobTry{}, jobTry{})
		t.now = all[m.r.Intn(len(all))]
		return
	}
	t.now, t.left = t.left[0], t.left[1:]
}

// asks is the request of a part.
func (t *jobTries) asks(m *wordLife, c charge) (string, error) {
	if t == nil || c.path != t.path {
		return m.ask(c)
	}
	x := t.now.first
	if c.desk == "p2" {
		x = t.now.second
	}
	return m.askNow(c, x)
}

// ends is the error of a try whose parts were all done.
func (t *jobTries) ends(m *wordLife, at place) error {
	if t == nil || at.path != t.path || !t.now.fails {
		return nil
	}
	m.doubt(at.path, "a job that failed after it did something")
	return errors.New("the receipt was not printed")
}

// stepCancelled is a Call with a Timeout of a child that pays, waits, and pays once more.
// Without Detach the library asks it to stop when the call is over.
const stepCancelled = "charge-of-a-cancelled-child"

func (m *wordLife) callCancelled(ctx workflow.Ctx, path string, s wordStep) (string, error) {
	pay := func(id string) func(workflow.Ctx) (string, error) {
		return func(ctx workflow.Ctx) (string, error) {
			at := m.whereIsChild(ctx, path)
			return workflow.Do(ctx, id, bankAct{name: s.what, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
				return m.ask(charge{path: at.at(id), run: at.run, what: s.what, desk: s.id + id, key: callKey(ctx), gen: at.gen, try: at.attempt})
			}}}, "")
		}
	}
	var second func(workflow.Ctx) (string, error)
	first := ""
	second = func(ctx workflow.Ctx) (string, error) {
		m.count["a child that paid went on to its end"]++
		id, err := pay("post")(ctx)
		return first + " " + id, err
	}
	fl := m.parked("pay-"+s.id, func(ctx workflow.Ctx) (string, error) {
		var err error
		first, err = pay("charge")(ctx)
		return first, err
	}, second)
	ids, err := workflow.Call(ctx, s.id, fl, "", workflow.Timeout(parkedTime))
	if errors.Is(err, workflow.ErrTimeout) {
		m.count["a child that paid was cancelled"]++
	}
	return ids, err
}
