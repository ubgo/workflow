package lives

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The kinds of steps of a random body.
const (
	stepKeyed   = "charge"          // a Do whose action sends its key
	stepUnkeyed = "charge-unkeyed"  // a Do whose action sends none
	stepRun     = "run"             // a Run
	stepPasses  = "passes-on-a-no"  // a Do whose action charges, or not, and then passes on the no of a run it started
	stepChild   = "child"           // a Call
	stepLate    = "charge-too-late" // a keyed Do whose time is over in every attempt after the first
	stepWaits   = "straggler"       // a Spawn of a child that still runs when the body goes on, and ends some time later
	stepChanged = "changed-promise" // a Do whose action says something else of itself since a release that came between its tries
	// An overtime child is one whose Call times out, and which stops after what its parent
	// did then.
	stepOvertime  = "child-overtime"
	stepReplaced  = "replaced-action"                // a keyed Do whose later attempts ask another provider
	stepRenamed   = "renamed-action"                 // a keyed Do whose action has another name in later attempts
	stepDrawn     = "drawn-action"                   // a Do whose action, promises and answer each attempt draws anew, and its refund too
	stepReleased  = "refund-released"                // a keyed Do whose refund changes with a release while it is at work
	stepParked    = "charge-of-a-child-that-waited"  // a Call with a Timeout of a child that waits before it charges
	stepSpawn     = "charge-of-an-item"              // a Spawn of two children that pay, and a wait for both
	stepPriced    = "priced-charge"                  // a keyed Do whose input is another one in some attempts
	stepScripted  = "scripted-charge"                // a Do whose tries end with no answer that the flow can have
	stepTries     = "charge-tried-three-times"       // a Do with three tries
	stepLaid      = "charge-of-many"                 // some keyed Do calls of one action under one id
	stepInFlight  = "charge-in-flight"               // a Do that a release changes while it is at work
	stepRefunds   = "charge-given-back-in-many-ways" // a keyed Do, whose refund is made as the seed names
	stepLoose     = "charge-of-a-detached-child"     // a Call or a Spawn with Detach of a child that fails, and is started again alone
	stepLooseBack = "charge-with-a-detached-refund"  // a keyed Do that a Call with Detach gives back, which is refused and then started again alone
	stepJoined    = "charge-with-joined-error"       // two keyed Do calls, whose errors are joined
	partOfJob     = "part-of-a-job"                  // one of the things a plain job does under its one key
	jobPasses     = "job-passes-on-no"               // a plain job that ends with the no of a run it started
)

// wordStep is one step of a random body. It does the same on every pass.
type wordStep struct {
	id, what   string
	kid        *wordBody // of a child
	charges    bool      // of an action that passes on a no: it charges first
	retry      bool      // a try that fails is made once more
	back       bool      // what it did is given back at once
	backBy     string    // who does it: a "child", one without a key, or ""
	looksFirst bool      // a child that gives it back later asks the bank what stands before it waits
	backOnce   bool      // it is given back in the first attempt alone
	backDone   bool      // it is given back only when it was done
	goesOn     bool      // the body goes on when the step or its refund failed
	slowOnce   bool      // a child stops too late in the first attempt alone
	byChild    bool      // one of two charges: a child makes it
	bySpawn    bool      // a detached child is the item of a Spawn
	promise    string    // what only the old release said of a changed action
	lists      [2]int    // how many items a Spawn has in the first attempt, and in the later ones
}

// wordBody is the body of a random run.
type wordBody struct {
	name     string
	version  int  // 0 is version 1
	upgrades bool // version 2 serves the runs of version 1 too
	tries    bool // a plain job whose body has three tries
	job      bool // a plain job: the steps are all done under the one key of the body
	steps    []wordStep
	end      string    // "done", "no" or "later"
	sold     bool      // in every attempt after the first it says no before its first step
	next     *wordBody // the generation after this one
	nextFrom int       // the first attempt that goes on to it: those before it end as end says
}

// failsUntil keeps the next generation for the attempts from this one on: the seed names what the ones
// before it come to, and they have to fail.
func (b *wordBody) failsUntil(attempt int) { b.nextFrom = attempt }

// goesOnFrom is the same for a body that must have a next generation.
func (b *wordBody) goesOnFrom(attempt int) {
	if b.next == nil {
		b.next = &wordBody{steps: []wordStep{{id: "later", what: stepKeyed, goesOn: true}}, end: "no"}
	}
	b.failsUntil(attempt)
}

func (b *wordBody) String() string {
	var out []string
	for _, s := range b.steps {
		say := s.id + " " + s.what
		for _, x := range []struct {
			word string
			is   bool
		}{{" charges", s.charges}, {" retry", s.retry}, {" back", s.back}, {" once", s.backOnce}, {" when done", s.backDone},
			{" by a " + s.backBy, s.backBy != ""}, {" looks first", s.looksFirst}, {" goes on", s.goesOn}, {" the first time", s.slowOnce}, {" made by a child", s.byChild},
			{" by a Spawn", s.bySpawn}} {
			if x.is {
				say += x.word
			}
		}
		if s.what == stepSpawn {
			say += fmt.Sprintf(" %d items, later %d", s.lists[0], s.lists[1])
		}
		if s.kid != nil {
			say += " " + s.kid.String()
		}
		out = append(out, say)
	}
	say := fmt.Sprintf("{%s; ends %s", strings.Join(out, "; "), b.end)
	if b.job {
		say = "job " + say
	}
	if b.sold {
		say += "; later attempts are sold out"
	}
	if b.next != nil {
		say += "; goes on "
		if b.nextFrom > 1 {
			say += fmt.Sprintf("from attempt %d ", b.nextFrom)
		}
		say += "as " + b.next.String()
	}
	return say + "}"
}

// wordWriter makes random bodies of the kinds of steps it is given.
type wordWriter struct {
	r      *rand.Rand
	kinds  []string
	jobs   bool // children, and the run itself, may be plain jobs
	strict bool // each step is given back, once or always
	late   bool // children may have two generations
	backs  bool // most steps are given back
	n      int
}

func (w *wordWriter) oneIn(n int) bool { return w.r.Intn(n) == 0 }

func (w *wordWriter) body(depth, generations int) *wordBody {
	b := &wordBody{end: []string{"done", "no", "no", "later"}[w.r.Intn(4)]}
	if depth == 0 && w.oneIn(8) || depth > 0 && w.r.Intn(2) == 0 {
		b.end = "done"
	}
	b.job = w.jobs && w.oneIn(2)
	b.sold = depth > 0 && w.oneIn(4)
	for range 1 + w.r.Intn(3) {
		w.n++
		s := wordStep{
			id:      fmt.Sprintf("s%d", w.n),
			what:    w.kinds[w.r.Intn(len(w.kinds))],
			charges: w.oneIn(2),
			retry:   w.oneIn(2),
			back:    w.oneIn(3) || w.strict || w.backs && w.oneIn(2),
			goesOn:  w.oneIn(2),
		}
		if w.oneIn(4) {
			s.backBy = "child"
		}
		s.backOnce, s.backDone = w.oneIn(3), w.oneIn(2)
		switch {
		case b.job && w.oneIn(4):
			s.what, s.goesOn = jobPasses, false
		case b.job:
			s.what, s.goesOn = partOfJob, false
		case (s.what == stepChild || s.what == stepOvertime) && depth == 2:
			s.what = stepKeyed
		case s.what == stepWaits:
			s.back = false
		case s.what == stepChanged:
			s.retry, s.promise = true, pick(w.r, promiseKeyed, promiseReads, promiseNothing)
		case s.what == stepParked:
			s.back, s.goesOn, s.backDone, s.backOnce, s.looksFirst = !w.oneIn(4), !w.oneIn(4), false, false, w.oneIn(2)
			if w.oneIn(2) {
				s.backBy = "child"
			}
		case s.what == stepLooseBack:
			s.back, s.goesOn = false, true
		case s.what == stepLoose:
			s.back, s.goesOn, s.bySpawn = false, true, w.oneIn(2)
		case s.what == stepLaid: // it gives back by itself
			s.back, s.goesOn = false, true
		case s.what == stepInFlight:
			s.retry, s.backBy, s.backOnce, s.backDone = true, "", false, true
		case s.what == stepCancelled:
			s.backBy, s.backDone, s.backOnce = "", false, false
		case s.what == stepSpawn: // a refund cannot be linked to it
			s.back = false
			s.lists = [2]int{w.r.Intn(4), w.r.Intn(4)}
			if w.oneIn(2) {
				s.lists[1] = s.lists[0]
			}
		case s.what == stepPriced, s.what == stepScripted:
			s.backBy, s.backOnce, s.backDone = "", false, false
		case s.what == stepRefunds:
			s.backBy, s.backOnce, s.backDone = "", false, false
		case s.what == stepReleased:
			s.back, s.backBy = true, ""
		case s.changes():
			s.backBy = ""
		case s.what == stepChild || s.what == stepOvertime:
			if s.what == stepOvertime {
				s.back, s.backDone, s.slowOnce = !w.oneIn(4), false, w.oneIn(2)
			}
			generations := 1
			if w.late && w.oneIn(2) {
				generations = 2
			}
			s.kid = w.body(depth+1, generations)
			s.kid.name = "flow-" + s.id
		}
		b.steps = append(b.steps, s)
	}
	if generations > 1 && !b.job {
		later := *w
		later.jobs = false // each generation of it makes calls
		b.next = later.body(depth, generations-1)
		w.n = later.n
	}
	return b
}

// isCall reports whether the step is a call of a child.
func (s wordStep) isCall() bool {
	return s.kid != nil || s.what == stepParked || s.what == stepCancelled || s.what == stepLoose || s.byChild
}

// flow is the flow of a body. Its result names the charges its caller is told of.
func (m *wordLife) flow(first *wordBody, path string) workflow.Flow[string, string] {
	opts := []workflow.DefineOption{workflow.Accepts(isReady), workflow.Version(max(1, first.version))}
	if m.options != nil {
		opts = append(opts, workflow.Accepts(isPrice))
	}
	if first.tries {
		opts = append(opts, workflow.JobRetry(threePolicy))
	}
	if first.upgrades {
		opts = append(opts, workflow.UpgradeFrom(1), workflow.ContinueFrom(1))
	}
	return workflow.Define(first.name, func(ctx workflow.Ctx, generation string) (string, error) {
		at := m.whereIs(ctx, path)
		generation = m.childPrice.begins(at, generation)
		b := first
		for range len(generation) {
			b = b.next
		}
		if callTime, isSlow := m.slow[path]; isSlow {
			m.over.KeepBack(ctx, callTime)
		}
		if b.sold && at.attempt > 1 {
			return "", m.saysNo(path, workflow.Permanent(errors.New("sold out")))
		}
		if (path == "" || m.prunes || m.below != nil) && at.gen > 1 { // the history of a run that waits may be pruned
			if _, err := workflow.Wait(ctx, "ready", isReady); err != nil {
				return "", err
			}
		}
		m.jobTries.begins(m, at)
		var ids []string
		if generation != "" {
			ids = append(ids, m.carried[path])
		}
		steps := b.steps
		if m.isOfNewVersion(ctx, first) {
			steps = append(slices.Clone(steps), wordStep{id: moreStep, what: stepKeyed, goesOn: true})
		}
		for _, s := range steps {
			if b.job {
				id, err := m.part(ctx, at, s)
				if err != nil {
					return "", err
				}
				ids = append(ids, id)
				continue
			}
			id, err := m.step(ctx, at, s)
			if err != nil && !s.goesOn {
				return "", m.saysNo(path, err)
			}
			ids = append(ids, id)
		}
		if err := m.jobTries.ends(m, at); err != nil {
			return "", err
		}
		if b.job && b.end != "done" && len(m.standing(path)) > 0 {
			m.doubt(path, "a job that failed after it did something")
		}
		switch {
		case b.next != nil && at.attempt >= b.nextFrom:
			m.carried[path] = strings.Join(ids, " ")
			return "", workflow.Ref[string, string](first.name).ContinueAsNew(ctx, generation+"+")
		case b.end == "done":
			return strings.Join(ids, " "), nil
		case b.end == "later":
			return "", errors.New("later")
		case b.job && len(m.standing(path)) > 0: // it knows of what it did, so it may not say no for all
			return "", errors.New("no courier")
		}
		m.saidNo[path] = true
		return "", m.saysNo(path, workflow.Permanent(errors.New("no courier")))
	}, opts...)
}

var isReady = workflow.NewSignal[string]("ready")

// bankAct is an action with a name.
type bankAct struct {
	name string
	provider
	promise string // what it says of itself, besides Keyed
}

func (a bankAct) Name() string   { return a.name }
func (a bankAct) ReadOnly() bool { return a.promise == promiseReads }
func (a bankAct) NoEffect() bool { return a.promise == promiseNothing }

// place is where a body runs.
type place struct {
	run          workflow.RunID
	path         string
	attempt, gen int
}

func (p place) at(id string) string { return strings.TrimPrefix(p.path+"/"+id, "/") }

func (m *wordLife) whereIs(ctx workflow.Ctx, path string) place {
	v, err := m.st.View(ctx, workflow.Info(ctx).Ref.ID)
	if err != nil {
		panic(err)
	}
	if path == "" { // what the run says of itself is about this pass
		clear(m.saidNo)
		clear(m.noOf)
	}
	delete(m.noOf, path)
	m.began = path
	at := place{v.Run, path, v.Attempt, v.Generation}
	m.codecs.begins(at)
	return at
}

// refusedRun is a run that a provider refused: a caller may take its no for its own.
var refusedRun = workflow.Define("receipt", func(ctx workflow.Ctx, _ string) (string, error) {
	return workflow.Do(ctx, "mail", bankAct{name: "mail", provider: provider{true, func(context.Context, string) (string, error) { return "", errNo }}}, "")
})

func passOn(ctx context.Context) (string, error) {
	_, err := workflow.RunInline(ctx, refusedRun, "")
	return "", fmt.Errorf("the receipt: %w", err)
}

// part is one thing of a plain job.
func (m *wordLife) part(ctx workflow.Ctx, at place, s wordStep) (string, error) {
	c := charge{path: at.path, run: at.run, what: s.what, desk: s.id, gen: at.gen, try: at.attempt, key: callKey(ctx)}
	if s.what == jobPasses {
		if s.charges {
			if id, err := m.ask(c); err != nil {
				return id, m.endsJob(at, err)
			}
		}
		m.doubt(at.path, "a no passed on")
		return passOn(ctx)
	}
	id, err := m.jobTries.asks(m, c)
	return id, m.endsJob(at, err)
}

// endsJob is the error of one thing of a plain job, which ends the job. Nobody but the job
// knows what it did before.
func (m *wordLife) endsJob(at place, err error) error {
	if err != nil && len(m.standing(at.path)) > 0 {
		m.doubt(at.path, "a job that failed after it did something")
	}
	return err
}

// step makes the call of a step, and gives back what it did when the step says so. It
// returns the charges that the caller of the body is told of.
func (m *wordLife) step(ctx workflow.Ctx, at place, s wordStep) (string, error) {
	path := at.at(s.id)
	var opts []workflow.CallOption
	if s.retry {
		opts = append(opts, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Nanosecond}))
	}
	if s.what == stepLate && at.attempt > 1 {
		opts = append(opts, workflow.Timeout(-1))
	}
	name, desk := m.actionNow(at, s, s.id, s.what)
	do := func(ctx context.Context) (string, error) {
		c := charge{path: path, run: at.run, what: s.what, desk: desk, gen: at.gen, try: at.attempt}
		if s.what == stepKeyed || s.what == stepLate || s.what == stepPasses || s.what == stepReleased || s.what == stepRefunds || s.changes() {
			c.key = callKey(ctx)
		}
		if m.childPrice != nil && at.path == m.childPrice.path {
			return m.childPrice.charges(m, c)
		}
		if s.what != stepPasses {
			return m.ask(c)
		}
		m.doubt(path, "a no passed on")
		if s.charges {
			if id, err := m.ask(c); err != nil {
				return id, err
			}
			m.answered.told = false // the yes of the bank is lost in the no of the receipt
		}
		return passOn(ctx)
	}
	m.setWay(at, s)
	s.back = m.isGivenBack(at, s) && !m.again.waits(m, at, s) && !m.above.waits(at)
	var ids string
	var err error
	switch s.what {
	case stepWaits:
		return "", m.leaveStraggler(ctx, path, s)
	case stepSpawn:
		return m.spawnItems(ctx, path, s)
	case stepBelow:
		return m.below.start(ctx, m, at, s)
	case stepLaid:
		return m.laidCalls(ctx, at, s)
	case stepLoose:
		ids, err = m.callLoose(ctx, path, s)
	case stepLooseBack:
		ids, err = m.chargeAndRefundLoose(ctx, at, s)
	case stepJoined:
		return m.joinedCalls(ctx, at, s)
	case stepMoved:
		return m.moved.payItems(ctx, at, s)
	case stepInFlight:
		if ids, err = m.chargeNow(ctx, at, s, opts); ids == "" { // a look has nothing to give back
			s.back = false
		}
	case stepChanged:
		ids, err = workflow.Do(ctx, s.id, m.changedAct(at, s), "", opts...)
	case stepDrawn:
		ids, err = workflow.Do(ctx, s.id, m.drawnAct(at, s), "", opts...)
	case stepKeyUse:
		ids, err = workflow.Do(ctx, s.id, m.keyUseAct(at, s), "", opts...)
	case stepPriced:
		ids, err = m.pricedCall(ctx, at, s)
	case stepScripted:
		ids, err = m.scriptedCall(ctx, at, s)
	case stepChild, stepOvertime:
		ids, err = workflow.Call(ctx, s.id, m.flow(s.kid, path), "", m.callOvertime(at, s)...)
		if werr := m.below.pause(ctx, at); werr != nil {
			return "", werr
		}
	case stepChildPriced:
		price, kid := m.childPrice.call(m, at, s)
		ids, err = workflow.Call(ctx, s.id, m.flow(kid, path), price)
	case stepLateCall:
		ids, err = workflow.Call(ctx, s.id, m.flow(s.kid, path), "", m.timeOfCall(at)...)
	case stepOption:
		ids, err = m.optionCall(ctx, at, s)
	case stepTries:
		ids, err = m.callThrice(ctx, at, s)
	case stepCancelled:
		ids, err = m.callCancelled(ctx, path, s)
	case stepParked:
		ids, err = m.callParked(ctx, path, s)
	case stepRun:
		ids, err = workflow.Run(ctx, s.id, do, opts...)
	default:
		keyed := s.what != stepUnkeyed
		act := bankAct{name: name, provider: provider{keyed, func(ctx context.Context, _ string) (string, error) { return do(ctx) }}}
		ids, err = workflow.Do(ctx, s.id, act, "", opts...)
	}
	if priced, back := m.isPriced(at, s); priced {
		s.back = back
	}
	m.hears(at, s, err)
	m.joined.hears(m, path, err)
	if err != nil && s.isCall() && s.goesOn && len(m.standing(path)) > 0 { // the result of the body may name what the child left, or not
		m.doubt(path, "a failed child whose caller went on")
	}
	if s.what == stepDrawn && m.draw(at, s, s.id).promise != "" { // a look has nothing to give back
		return ids, err
	}
	if !s.back || s.backOnce && m.wasBack(at, s) || s.backDone && err != nil {
		return ids, err
	}
	of := func() []*charge { return m.told(ids) }
	if err != nil { // it asks the bank for what the call did, and of a child for all that its error may name
		of = func() []*charge {
			if strings.Contains(err.Error(), "an earlier attempt") { // it is told of what stands from before
				return slices.DeleteFunc(m.standing(path), func(c *charge) bool { return c.replaced && c.key != "" })
			}
			if m.keyUse != nil {
				return m.keyUse.found(m, at, s.id)
			}
			made := m.madeIn(at, s.id)
			return slices.DeleteFunc(m.childPrice.ofChild(at.run, path, m.current(path)), func(c *charge) bool { return !s.isCall() && c.try != made })
		}
	}
	if all := of; s.isCall() { // it takes a refund for made that the child asked for and heard nothing of
		of = func() []*charge {
			return slices.DeleteFunc(all(), func(c *charge) bool { return m.prunes && c.mute })
		}
	}
	wereBack := m.olderBack(at, path)
	if berr := m.refund(ctx, at, s, of); berr != nil {
		return ids, errors.Join(err, berr)
	}
	if err != nil && s.what != stepRefunds && strings.Contains(err.Error(), "an earlier attempt") {
		for _, c := range m.olderBack(at, path) { // the flow was told of it, and its refund has a link to that call
			if !slices.Contains(wereBack, c) && !slices.Contains(m.linked, c) {
				m.linked = append(m.linked, c)
				m.count[backAsTold]++
			}
		}
	}
	if err != nil && strings.Contains(err.Error(), "with another input") { // the refund may be of that one: a person is asked
		m.doubt(path, "a refund after a no to another input")
	}
	if back := m.olderBack(at, path); len(back) > 0 && m.codecs.isOfOlder(err) {
		m.linked = append(m.linked, back...)
		m.doubt(path, "a refund of what an older call did")
	}
	if s.isCall() && at.attempt > 1 && len(m.standing(path)) > 0 {
		m.doubt(path, "a refund that may speak for an earlier attempt")
	}
	return "", err
}

// wasBack reports whether an earlier attempt gave the step back, and this one does it no
// more. An attempt that still has the refund in its history has to come by it again.
func (m *wordLife) wasBack(at place, s wordStep) bool {
	path := at.at(s.id)
	first, ok := m.backIn[path]
	if !ok {
		m.backIn[path] = at.attempt
	}
	if !ok || first == at.attempt {
		return false
	}
	v, err := m.read(at.run)
	if err != nil {
		m.Fatal(err, m.log)
	}
	return !slices.ContainsFunc(v.Records, func(r journal.Record) bool { return pathOf(r.Key) == s.id+"-back" })
}

// refund gives back what the call just made did.
func (m *wordLife) refund(ctx workflow.Ctx, at place, s wordStep, of func() []*charge) error {
	call, ok := workflow.LastCall(ctx)
	if !ok {
		return nil
	}
	m.refunding = at.at(s.id)
	defer func() { m.refunding = "" }()
	if m.linkLater != nil && at.at(s.id) == m.linkLater.path {
		return m.refundLinked(ctx, at, s, call, of)
	}
	if m.refunders != nil && at.path == "" {
		return m.refundAs(ctx, at, s, call, of)
	}
	if s.what == stepReleased {
		return m.refundInFlight(ctx, at, s, call, of)
	}
	if s.isCall() {
		m.callsBack[at.at(s.id)] = true
	}
	if m.childPrice != nil && at.path == m.childPrice.path {
		m.count["a child gave its own charge back"]++
	}
	ctx = workflow.Compensating(ctx, call)
	if s.what == stepParked && s.backBy != "" {
		return m.refundParked(ctx, at, s)
	}
	if s.isPlainBack() {
		return m.refundPlain(ctx, at, s, of)
	}
	name, desk := m.actionNow(at, s, s.id+"-back", "refund")
	keyed := m.again == nil || m.again.keyed
	if s.what == stepDrawn {
		d := m.draw(at, s, s.id+"-back")
		keyed, name = d.keyed, name+d.name
		if d.name == movedAction {
			desk += movedAction
		}
	}
	act := bankAct{name: name, provider: provider{keyed, func(ctx context.Context, _ string) (string, error) {
		if !keyed {
			return m.refundWithoutKey(at, s, of)
		}
		return m.giveBack(desk+" "+callKey(ctx), at.at(s.id), of)
	}}}
	if s.backBy == "child" {
		_, err := workflow.Call(ctx, s.id+"-back", workflow.Define("give-back", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Do(ctx, "refund", act, "")
		}), "")
		return err
	}
	_, err := workflow.Do(ctx, s.id+"-back", act, "")
	return err
}

// refundWithoutKey gives back with nothing that tells the bank a second try from the first.
// The process may die before the answer is written: the next one then sends the refund again
// in the same attempt, as the docs say of a call without a key, and that is no fault. Sent
// twice in an attempt in which no process died, it is one, and giveBack counts it.
func (m *wordLife) refundWithoutKey(at place, s wordStep, of func() []*charge) (string, error) {
	path, died := at.at(s.id), m.count["a process died"]
	sent := fmt.Sprintf("%s %s %d", at.run, path, at.attempt)
	before, isAgain := m.unkeyed[sent]
	m.unkeyed[sent] = died
	if !isAgain || before == died {
		return m.giveBack("", path, of)
	}
	m.say("  refund of %s: sent again after a crash, without a key", path)
	m.count["a refund without a key sent again after a crash"]++
	owed := m.owed[path]
	delete(m.owed, path)
	id, err := m.giveBack("", path, of)
	if err != nil && len(m.owed[path]) == 0 { // a later attempt that pays it once more is still a fault
		m.owed[path] = owed
	}
	return id, err
}

// isForgotten reports whether both sides forgot a charge of an earlier attempt: the bank, which
// says no to it now, and the run, whose generation of then was pruned. The call cannot know
// better then; undo still names the generation.
func (m *wordLife) isForgotten(at place, c *charge) bool {
	if !m.forgets || !m.pruned || c.run != at.run || c.try >= at.attempt {
		return false
	}
	v, err := m.read(at.run)
	if err != nil {
		m.Fatal(err, m.log)
	}
	return slices.ContainsFunc(v.Past, func(s journal.Stretch) bool { return s.Pruned != nil && s.Generation == c.gen && s.Attempt == c.try })
}

// hears holds the error of a call to the bank: a permanent one says that nothing was done.
func (m *wordLife) hears(at place, s wordStep, err error) {
	path := at.at(s.id)
	stand := slices.DeleteFunc(m.current(path), func(c *charge) bool { return m.isForgotten(at, c) })
	if !s.isCall() { // a caller hears of an older child too
		stand = m.childPrice.ofChild(at.run, path, stand)
	}
	switch {
	case err == nil:
	case workflow.IsPermanent(err) && len(stand) > 0:
		m.lie("a caller of a "+s.what+" hears a no that is permanent, and a "+stand[0].what+" stands", "%s: %v", path, err)
	case s.what == stepLate && errors.Is(err, workflow.ErrTimeout) && len(stand) > 0 && !strings.Contains(err.Error(), "an earlier attempt"):
		m.lie("a call whose time was over does not say that an earlier attempt did it", "%s: %v", path, err)
	case errors.Is(err, errNo) && s.what == stepKeyed && m.whyMaybe(path) == "" && len(stand) == 0 && !workflow.IsPermanent(err) && !m.unclear:
		m.lie("a caller hears a plain no that is not permanent", "%s: %v", path, err)
	case (s.what == stepChild || s.what == stepChildPriced) && m.noOf[path] && !workflow.IsPermanent(err) && m.isAllClear(path):
		m.lie("a caller hears that a child left something, and all is clear", "%s: %v", path, err)
	}
}

// namesOfCalls are the calls of the current generation that a reset may begin from, a refund
// that did not end well too.
func namesOfCalls(v journal.View) (out []string) {
	kinds := []journal.Kind{journal.KindDo, journal.KindRun, journal.KindCall, journal.KindSpawn}
	for _, r := range v.Records {
		if (r.Compensates == "" || r.Status == journal.StatusFailed) && slices.Contains(kinds, r.Kind) {
			out = append(out, r.Key)
		}
	}
	if len(out) == 0 {
		return []string{journal.FromBody}
	}
	return out
}
