package lives

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// stepBelow is a charge by each of one or two runs that a child starts. The child ends done and
// tells its caller of those charges alone that it heard of.
const stepBelow = "charge-of-a-run-below"

// How the child starts these runs.
const (
	byCall       = "a Call"
	byLooseCall  = "a Call with Detach"
	bySpawn      = "a Spawn"
	byLooseSpawn = "a Spawn with Detach"
)

var waysToStart = []string{byCall, byLooseCall, bySpawn, byLooseSpawn}

// What one of them comes to.
const (
	paysDone      = "paid and ended done"
	paysFails     = "paid and then failed"
	paysUnheard   = "paid and got no answer"
	paysNot       = "was declined"
	paysCancelled = "paid and was cancelled then"
	paysLate      = "paid after the child that started it had ended"
	paysAlone     = "was declined and paid as it was started again alone"
	givesBackNow  = "paid and gave that back, and then waited"
	backAsAlone   = "paid and failed, and gave that back as it was started again alone"
)

var allBelow = []string{paysDone, paysFails, paysUnheard, paysNot, paysCancelled, paysLate, paysAlone, givesBackNow, backAsAlone}

const (
	unheardBelow    = "a run whose end its caller did not take, or that left something"
	toldBelowDone   = "a child that ended done was given back over a run that "
	gaveBackUnheard = "a run below a child that ended done, whose end that child did not take, had given its own charge back, as it "
	startedBy       = "a child that ended done left something of a run that it started by "
)

// belowStories are what these lives must have come to. A run that paid and ended done is unheard
// only below a child that did not wait.
var belowStories = func() (out []string) {
	for _, comes := range allBelow {
		switch comes {
		case paysNot:
		case givesBackNow, backAsAlone:
			out = append(out, gaveBackUnheard+comes)
		default:
			out = append(out, toldBelowDone+comes)
		}
	}
	for _, way := range waysToStart {
		out = append(out, startedBy+way)
	}
	return out
}()

// runsBelow is what the seed names of an order that gives a child back which ended done.
type runsBelow struct {
	way         string
	comes       map[string]string // by item
	waits       bool              // the child waits for its Spawn
	staysOut    bool              // one that pays late does it after the refund
	runs        map[workflow.RunID]*runBelow
	isOver      map[workflow.RunID]bool // the children that went past the step
	hasPaused   bool
	isPaused    bool // the order waits between the child and its refund
	isContinued bool // the child goes on as a new generation once it has started them
}

// runBelow is one of these runs.
type runBelow struct {
	flow     workflow.Flow[string, string]
	parent   workflow.RunID
	item     string
	path     string
	id       string // the charge that it told of as it ended done
	isMended bool   // somebody starts it again alone
	isBack   bool   // it gave its charge back itself
}

// giveDoneBack makes the order one child that ends done and is given back by what it told. The
// seed names how the child starts its runs, what each comes to, whether the child waits for them,
// goes on as a new generation and is a child of a child, and what the bank says to the refund.
// That makes 5184 orders.
func (m *wordLife) giveDoneBack(seed int64) {
	draw := seedDraw(spread(seed, 4*9*3*2*2*2*2*3))
	b := &runsBelow{
		way: waysToStart[draw(4)], comes: map[string]string{"x": allBelow[draw(9)]},
		runs: map[workflow.RunID]*runBelow{}, isOver: map[workflow.RunID]bool{},
	}
	if second := []string{"", paysDone, paysFails}[draw(3)]; second != "" {
		b.comes["y"] = second
	}
	b.waits, b.staysOut, b.isContinued = draw(2) == 0, draw(2) == 0, draw(2) == 0
	isDeep := draw(2) == 0
	m.refundsSay = []int{[]int{answers, refundUnheard, refundRefused}[draw(3)]}
	m.below = b

	kid := &wordBody{name: "flow-starts", end: "done", steps: []wordStep{{id: "runs", what: stepBelow}}}
	if b.isContinued {
		kid.next = &wordBody{end: "done"}
	}
	if isDeep {
		kid = &wordBody{name: "flow-between", end: "done", steps: []wordStep{{id: "starts", what: stepChild, kid: kid}}}
	}
	m.top.steps, m.top.job, m.top.end = m.top.steps[:1], false, "no"
	if (seed+seed/3)%2 == 0 {
		m.top.next = nil
	}
	s := &m.top.steps[0]
	*s = wordStep{id: s.id, what: stepChild, kid: kid, back: true, goesOn: true}
}

// start starts the runs, and returns the charges that the child heard of.
func (b *runsBelow) start(ctx workflow.Ctx, m *wordLife, at place, s wordStep) (string, error) {
	path := at.at(s.id)
	items := []string{"x"}
	if b.comes["y"] != "" {
		items = append(items, "y")
	}
	var heard []string
	isHeard := map[string]bool{} // by item: one that gave its own charge back has no id to tell
	var err error
	if b.way == byCall || b.way == byLooseCall {
		for _, item := range items {
			var opts []workflow.ChildOption
			if b.way == byLooseCall {
				opts = append(opts, workflow.Timeout(parkedTime), workflow.Detach())
			}
			id, err := workflow.Call(ctx, s.id+item, b.flow(m, path+item, false), item, opts...)
			if errors.Is(err, workflow.ErrWaiting) {
				return "", err
			}
			if err == nil {
				heard, isHeard[item] = append(heard, id), true
			}
		}
	} else if heard, err = b.spawn(ctx, m, path, s, items); err != nil {
		return "", err
	}
	b.isOver[at.run] = true
	for _, r := range b.runs {
		if r.parent == at.run && !isHeard[r.item] && (r.id == "" || !slices.Contains(heard, r.id)) {
			m.doubt(r.path, unheardBelow)
			b.tells(m, r)
		}
	}
	return strings.Join(heard, " "), nil
}

func (b *runsBelow) spawn(ctx workflow.Ctx, m *wordLife, path string, s wordStep, items []string) (heard []string, err error) {
	var opts []workflow.SpawnOption
	if b.way == byLooseSpawn {
		opts = append(opts, workflow.Detach())
	}
	group, err := workflow.Spawn(ctx, s.id, b.flow(m, path, true), items, opts...)
	if err != nil || !b.waits {
		return nil, err
	}
	all, err := workflow.Wait(ctx, s.id+"-all", group.Done())
	for _, c := range all.Children {
		if c.Out != "" {
			heard = append(heard, c.Out)
		}
	}
	return heard, err
}

// tells counts a run of which something stands that the child did not tell of.
func (b *runsBelow) tells(m *wordLife, r *runBelow) {
	if r.isBack {
		m.count[gaveBackUnheard+b.comes[r.item]]++
	} else if len(m.standing(r.path)) > 0 {
		m.count[toldBelowDone+b.comes[r.item]]++
		m.count[startedBy+b.way]++
	}
}

// flow is the flow of such a run, which gets its item.
func (b *runsBelow) flow(m *wordLife, path string, isItem bool) workflow.Flow[string, string] {
	var fl workflow.Flow[string, string]
	fl = workflow.Define("pays-below", func(ctx workflow.Ctx, item string) (string, error) {
		at := m.whereIsChild(ctx, path)
		if isItem {
			at = m.whereIsItem(ctx, path)
		}
		r := b.runs[at.run]
		if r == nil {
			v, err := m.read(at.run)
			if err != nil {
				m.Fatal(err, m.log)
			}
			r = &runBelow{flow: fl, parent: v.Parent.Run, item: item, path: at.path}
			b.runs[at.run] = r
		}
		comes := b.comes[item]
		wait := func() error {
			m.waiting[at.run] = fl
			_, err := workflow.Wait(ctx, "over", isOver)
			return err
		}
		if comes == paysLate {
			if err := wait(); err != nil {
				return "", err
			}
		}
		id, err := workflow.Do(ctx, "charge", bankAct{name: stepBelow, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
			c := charge{path: at.at("charge"), run: at.run, what: stepBelow, desk: item, key: callKey(ctx), gen: at.gen, try: at.attempt}
			if b.isOver[r.parent] { // whatever it comes to, its caller went on without it
				defer b.tells(m, r)
				m.doubt(r.path, unheardBelow)
			}
			return b.ask(m, r, c)
		}}}, item)
		if err != nil {
			return "", err
		}
		if comes == paysCancelled {
			if err := wait(); err != nil {
				return "", err
			}
		}
		if comes == paysFails && at.attempt == 1 || comes == backAsAlone && !r.isMended {
			return "", errors.New("no courier for " + item)
		}
		if comes == givesBackNow || comes == backAsAlone {
			if err := b.giveBackItself(ctx, m, r, id); err != nil {
				return "", err
			}
			return "", wait()
		}
		r.id = id
		return id, nil
	}, workflow.Accepts(isOver))
	return fl
}

// giveBackItself is a run that gives its own charge back, and hears that it worked. The child that
// started it may have gone on without it, and then nobody tells the order.
func (b *runsBelow) giveBackItself(ctx workflow.Ctx, m *wordLife, r *runBelow, id string) error {
	call, ok := workflow.LastCall(ctx)
	if !ok {
		return nil
	}
	path := r.path + "/charge"
	back := provider{true, func(ctx context.Context, _ string) (string, error) {
		works := answers
		m.refundSays = &works
		defer func() { m.refundSays = nil }()
		if b.isOver[r.parent] {
			m.doubt(r.path, unheardBelow)
		}
		r.isBack = true
		return m.giveBack(r.item+" "+callKey(ctx), path, func() []*charge { return m.told(id) })
	}}
	_, err := workflow.Do(workflow.Compensating(ctx, call), "charge-back", bankAct{name: "refund", provider: back}, r.item)
	return err
}

// ask asks the bank, which says in the first attempt what the seed names.
func (b *runsBelow) ask(m *wordLife, r *runBelow, c charge) (string, error) {
	if c.try == 1 {
		said := answers
		switch b.comes[r.item] {
		case paysUnheard:
			said = madeUnheard
		case paysNot, paysAlone:
			said = declines
		}
		m.next = map[int]int{c.try: said}
		defer func() { m.next = nil }()
	}
	if r.isMended {
		m.next = map[int]int{c.try: answers}
		defer func() { m.next = nil }()
	}
	return m.ask(c)
}

// pause lets the order wait between the child and its refund.
func (b *runsBelow) pause(ctx workflow.Ctx, at place) error {
	if b == nil || at.path != "" || at.gen > 1 {
		return nil
	}
	_, err := workflow.Wait(ctx, beforeRefund, isReady)
	return err
}

const beforeRefund = "before-the-refund"

// pauses reports whether the order stops now as one that waits for that.
func (b *runsBelow) pauses(w workflow.Waiting) bool {
	if b == nil || !strings.HasPrefix(w.Key, beforeRefund) {
		return false
	}
	b.hasPaused = !b.hasPaused
	b.isPaused = b.hasPaused
	return b.isPaused
}

// passes lets happen what does while the order waits: a run goes on or is cancelled, the time of
// its Call is over, or one is started again alone. It reports whether the order may go on.
func (b *runsBelow) passes(m *wordLife) bool {
	if b == nil {
		return false
	}
	wasPaused := b.isPaused
	b.isPaused = false
	isAny := wasPaused
	for _, v := range m.stragglers() {
		r := b.runs[v.Run]
		switch {
		case r == nil, wasPaused && b.staysOut && b.comes[r.item] == paysLate:
			continue
		case b.comes[r.item] == paysCancelled:
			b.cancel(m, v)
		case !wasPaused && b.way == byLooseCall:
			m.over.Pass(2 * parkedTime)
			m.say("the time of the call of %s is over", r.path)
			return true
		default:
			m.goOn(v)
		}
		isAny = true
	}
	if wasPaused {
		b.startAlone(m)
	}
	return isAny
}

// cancel ends one of them that waits, as an operator does.
func (b *runsBelow) cancel(m *wordLife, v journal.View) {
	begun, err := m.st.Begin(bg, journal.BeginRequest{Run: v.Run, Operator: true, Now: m.host().Now()})
	if err != nil {
		m.Fatal(err, m.log)
	}
	if _, err := m.st.Settle(bg, begun.Lease, journal.Settlement{Run: v.Run, Status: journal.RunCancelled, Now: m.host().Now()}); err != nil {
		m.Fatal(err, m.log)
	}
	m.say("the run %s is cancelled", b.runs[v.Run].path)
}

// startAlone starts those again that wait for that. The library refuses it as long as the run
// above has to do with them.
func (b *runsBelow) startAlone(m *wordLife) {
	for _, id := range sortedRuns(b.runs) {
		r := b.runs[id]
		v, err := m.read(id)
		if errors.Is(err, journal.ErrNotFound) || b.comes[r.item] != paysAlone && b.comes[r.item] != backAsAlone || r.isMended {
			continue
		}
		if err != nil {
			m.Fatal(err, m.log)
		}
		if v.Status != journal.RunFailed {
			continue
		}
		m.seeEnds()
		before := len(m.charges)
		r.isMended = true
		_, err = workflow.RunInline(bg, r.flow, r.item, workflow.Store(m.st), workflow.Clock(m.host()), workflow.RunIDOf(id), workflow.ResetFrom("charge#0"))
		r.isMended = len(m.charges) > before || r.isBack
		m.say("the run %s is started again alone: %v", r.path, err)
		if !r.isMended {
			continue
		}
		m.count[startedAlone]++
		if r.isBack {
			b.tells(m, r)
			if b.isContinued && m.tidies.Intn(2) == 0 { // the generation that started it goes, and with it how that heard of it
				m.prune()
				m.doubt("", "a pruned generation")
			}
		}
	}
}

func sortedRuns(runs map[workflow.RunID]*runBelow) (out []workflow.RunID) {
	for id := range runs {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// inputOfRun is the input of one of them, "" for another run.
func (b *runsBelow) inputOfRun(id workflow.RunID) string {
	if b == nil || b.runs[id] == nil {
		return ""
	}
	return b.runs[id].item
}
