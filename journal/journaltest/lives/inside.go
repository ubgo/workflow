package lives

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// InsidePoint is a moment of a pass at which somebody else acts.
type InsidePoint string

// The moments: before and after each call of the store that a pass makes, and while an action works.
const (
	BeforeBegin  InsidePoint = "before a run is taken"
	AfterBegin   InsidePoint = "after a run is taken"
	AfterRead    InsidePoint = "after the history is read"
	BeforePut    InsidePoint = "before a call is saved"
	AfterPut     InsidePoint = "after a call is saved"
	BeforeSettle InsidePoint = "before a run is given back"
	AfterSettle  InsidePoint = "after a run is given back"
	AtCharge     InsidePoint = "while the charge is at work"
	BeforeAdmit  InsidePoint = "before a slot is asked for"
	AfterAdmit   InsidePoint = "after a slot was asked for"
	BeforeRenew  InsidePoint = "before a lease is renewed"
	AfterRenew   InsidePoint = "after a lease is renewed"
	Withdrawn    InsidePoint = "when the end of a child was withdrawn"
	BeforeTry    InsidePoint = "in a hook before a try"
	AfterTry     InsidePoint = "in a hook after a try"
	Told         InsidePoint = "as an observer is told"
)

var insidePoints = []InsidePoint{BeforeBegin, AfterBegin, AfterRead, BeforePut, AfterPut, BeforeSettle, AfterSettle, AtCharge}

var workerPoints = []InsidePoint{BeforeAdmit, AfterAdmit, BeforeRenew, AfterRenew}

// WorkerPoints are the moments of a worker: those of a pass, and those of a slot and a lease.
func WorkerPoints() []InsidePoint {
	return append(slices.Clone(insidePoints), workerPoints...)
}

// What somebody does there.
const (
	insideReset     = "an operator resets a failed child alone"
	insideResetPlay = "an operator resets a failed child alone, and it ends at once"
	insideCancelKid = "an operator cancels a child"
	insideSignal    = "a child gets its signal"
	insideCancel    = "an operator cancels the run"
	insideDeath     = "the process dies"
)

var insideActs = []string{insideReset, insideResetPlay, insideCancelKid, insideSignal, insideCancel, insideDeath}

const (
	insideBesideCharge = "somebody acted while a charge was at work in a branch"
	insideWithdrawn    = "the end of a child was withdrawn while the run took it"
	insideBoth         = "the end of a child was withdrawn while the run took it, a charge was at work for longer than the grace, and no process died"
	insideDone         = "the run came to its end over what was done inside its passes"
)

// InsideWorkerStories are those of an order that workers play.
func InsideWorkerStories() []string {
	out := append(InsideStories(), insideBoth)
	for _, p := range workerPoints {
		out = append(out, "somebody acted "+string(p))
	}
	return out
}

// InsideSQLStories are what some life of a few must have come to.
func InsideSQLStories() []string {
	return []string{insideBesideCharge, insideDone, insideDeath}
}

// InsideStories are what some life of a thousand must have come to.
func InsideStories() []string {
	out := append([]string{insideBesideCharge, insideWithdrawn, insideDone}, insideActs...)
	for _, p := range insidePoints {
		out = append(out, "somebody acted "+string(p))
	}
	return out
}

// insideAct is one thing that somebody does, at the nth time that a pass comes to the point.
type insideAct struct {
	point InsidePoint
	nth   int
	what  string
	kid   int // which child it is about, when there are several
}

// insideKid is one child.
type insideKid struct {
	fails, waits bool // its first attempt fails; it waits for a signal first
	shipped      int
	resets       int
	isCancelled  bool // somebody cancelled it alone
}

var insideGo = workflow.NewSignal[string]("go")

// InsideHost plays the order by workers, as an engine does. Its workers call at around each call of their
// backend, and at with Withdrawn when a save was refused since the end of a child was withdrawn.
type InsideHost struct {
	Start func(order workflow.Flow[string, string]) (workflow.RunID, error)
	Work  func(defs ...workflow.Definition) error // begins to work on it
	Die   func()                                  // the worker dies, and another one goes on
	Reset func(run workflow.RunID, from string) error
}

// insideTick is how long the life waits before it looks at an order that workers play.
const insideTick = 5 * time.Second

// insideLife is a run with children that report each end, and a charge without a key at work in a
// branch, while somebody else acts inside its passes.
type insideLife struct {
	testing.TB
	st    WordStore
	host  *InsideHost // nil: the life plays the order itself, in this process
	id    workflow.RunID
	acts  []insideAct
	grace time.Duration
	takes time.Duration // how long the charge is at work
	naps  bool          // the order sleeps while its children run, so that it hears of them while the charge is at work
	looks int           // how many calls the body makes before it hears of its children
	over  chan struct{}

	mu          sync.Mutex // guards all below
	kids        []insideKid
	times       map[InsidePoint]int
	charged     int
	atWork      bool // the charge is
	looked      map[int]int
	heard       map[int]workflow.ChildResult[string]
	isCancelled bool // somebody cancelled the run
	hasDied     bool
	process     *dyingStore
	log         []string
	fault, how  string
	count       map[string]int
}

// Inside is the life of an order whose children report each end, beside a charge without a key that
// a branch makes. Somebody else acts one to three times inside the passes, at a call of the store:
// a reset, a cancel or a signal of a child, a cancel of the order, or its process dies. Who is right is told by
// this life alone: while no process dies each action is made once, and a child's once more for
// each reset of it; the order comes to its end by itself; and what it heard of a child is
// what that child came to.
func Inside(t testing.TB, st WordStore, run workflow.RunID, seed int64, grace time.Duration) Life {
	return insideOf(t, st, run, seed, grace, nil)
}

// InsideWorkers is the same life of an order that workers play, over the store that st reads. host is asked once,
// with what the workers call at each moment.
func InsideWorkers(t testing.TB, st WordStore, seed int64, grace time.Duration, host func(at func(InsidePoint)) InsideHost) Life {
	return insideOf(t, st, "", seed, grace, host)
}

func insideOf(t testing.TB, st WordStore, run workflow.RunID, seed int64, grace time.Duration, host func(at func(InsidePoint)) InsideHost) Life {
	r := rand.New(rand.NewSource(seed))
	m := &insideLife{
		TB: t, st: st, id: run, grace: grace, takes: pick(r, 0, grace/2, 3*grace), looks: r.Intn(3), over: make(chan struct{}),
		times: map[InsidePoint]int{}, looked: map[int]int{}, heard: map[int]workflow.ChildResult[string]{}, count: map[string]int{},
	}
	defer close(m.over)
	for range 1 + r.Intn(3) {
		m.kids = append(m.kids, insideKid{fails: r.Intn(2) == 0, waits: r.Intn(3) == 0})
	}
	for range 1 + r.Intn(3) {
		a := insideAct{pick(r, insidePoints...), 1 + r.Intn(8), pick(r, insideActs...), r.Intn(len(m.kids))}
		if a.point == AtCharge {
			a.nth = 1
		}
		m.acts = append(m.acts, a)
	}
	m.say("seed %d: children %+v; the charge takes %v of a grace of %v; %d looks; acts %+v", seed, m.kids, m.takes, grace, m.looks, m.acts)
	if host == nil {
		m.play(grace)
	} else {
		h := host(m.at)
		m.host, m.naps = &h, r.Intn(2) == 0
		for i := range m.acts { // after the saves of the children too
			if m.acts[i].point != AtCharge && m.naps {
				m.acts[i].nth += r.Intn(12)
			}
			if r.Intn(3) == 0 {
				m.acts[i].point = pick(r, workerPoints...)
			}
		}
		if m.naps && r.Intn(3) == 0 { // the one that two children and a slow charge make possible
			m.kids = []insideKid{{fails: true}, {waits: true}}
			m.takes, m.acts = 3*grace, []insideAct{{pick(r, AtCharge, BeforePut), 1, pick(r, insideReset, insideResetPlay), 0}}
			if m.acts[0].point == BeforePut {
				m.acts[0].nth = 6 + r.Intn(10)
			}
		}
		m.say("children %+v; the charge takes %v", m.kids, m.takes)
		m.say("the order naps: %v; acts %+v", m.naps, m.acts)
		m.playByWorkers()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	life := Life{Log: slices.Clone(m.log), Count: m.count}
	if m.fault != "" {
		m.count[m.fault]++
		life.Faults = map[string]string{m.fault: m.how + "\n" + strings.Join(m.log, "\n")}
	}
	return life
}

// say, lie and the fields under m.mu are used with it held, or before anything runs.
func (m *insideLife) say(format string, a ...any) { m.log = append(m.log, fmt.Sprintf(format, a...)) }

func (m *insideLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

func (m *insideLife) locked(do func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	do()
}

func (m *insideLife) once() workflow.CallOption {
	return workflow.Retry(workflow.RetryPolicy{Attempts: 1})
}

// kid is the flow of the children: one waits for its signal, and then each ships once.
func (m *insideLife) kid() workflow.Flow[int, string] {
	return workflow.Define("inside-kid", func(ctx workflow.Ctx, n int) (string, error) {
		if m.kids[n].waits { // never written again
			if _, err := workflow.Wait(ctx, "go", insideGo); err != nil {
				return "", err
			}
		}
		return workflow.Run(ctx, "ship", func(context.Context) (string, error) {
			m.mu.Lock()
			defer m.mu.Unlock()
			k := &m.kids[n]
			k.shipped++
			m.say("  child %d ships, time %d", n, k.shipped)
			if k.fails && k.shipped == 1 {
				return "", errors.New("the depot is closed")
			}
			return parcelOf(k.shipped, n), nil
		}, m.once())
	}, workflow.Accepts(insideGo))
}

func (m *insideLife) flow() workflow.Flow[string, string] {
	kid := m.kid()
	return m.takesPlace(workflow.Define("inside-order", func(ctx workflow.Ctx, _ string) (string, error) {
		var items []int
		for n := range m.kids {
			items = append(items, n)
		}
		g, err := workflow.Spawn(ctx, "kids", kid, items, workflow.ReportEach())
		if err != nil {
			return "", err
		}
		if m.naps {
			if err := workflow.Sleep(ctx, "nap", 2*insideTick); err != nil {
				return "", err
			}
		}
		pay := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			bank := provider{false, func(context.Context, string) (string, error) { return m.charge() }}
			return workflow.Do(ctx, "charge", bankAct{name: "charge", provider: bank}, "", m.once())
		})
		for n := range m.looks {
			if _, err := workflow.Run(ctx, fmt.Sprintf("look%d", n), func(context.Context) (bool, error) {
				m.locked(func() { m.looked[n]++ })
				return true, nil
			}, m.once()); err != nil {
				return "", err
			}
		}
		heard := map[int]workflow.ChildResult[string]{}
		for range items {
			one, err := workflow.Wait(ctx, "ended", g.Ended())
			if err != nil {
				return "", err
			}
			if _, twice := heard[one.Index]; twice {
				m.locked(func() { m.lie("a run hears twice of one child", "%+v, and before %+v", one, heard[one.Index]) })
			}
			heard[one.Index] = one
		}
		m.locked(func() { m.heard = heard })
		return pay.Get(ctx)
	}))
}

// takesPlace has the order ask for a slot, which is always free, when workers play it.
func (m *insideLife) takesPlace(order workflow.Flow[string, string]) workflow.Flow[string, string] {
	if m.host == nil {
		return order
	}
	return order.LimitBy(1, func(string) string { return "till" })
}

// charge is an action at a provider that knows no key.
func (m *insideLife) charge() (string, error) {
	m.locked(func() {
		m.charged++
		m.atWork = true
		m.say("  the charge begins, time %d", m.charged)
		if m.charged > 1 && !m.hasDied {
			m.lie("a charge at work is given up and made again, and no process died", "%d times", m.charged)
		}
	})
	m.at(AtCharge)
	if m.takes > 0 {
		over := time.NewTimer(m.takes)
		defer over.Stop()
		select {
		case <-over.C:
		case <-m.over: // the life is over, and nobody waits for it
		}
	}
	m.locked(func() {
		m.atWork = false
		m.say("  the charge is made")
	})
	return "paid", nil
}

// at is called at each point of a pass.
func (m *insideLife) at(p InsidePoint) {
	var acts []insideAct
	m.locked(func() {
		m.times[p]++
		if p == Withdrawn {
			m.say("the end of a child was withdrawn while the run took it; the charge is at work: %v", m.atWork)
			if m.count[insideWithdrawn]++; m.atWork && !m.hasDied && m.takes > m.grace {
				m.count[insideBoth]++
			}
		}
		for _, a := range m.acts {
			if a.point == p && a.nth == m.times[p] {
				acts = append(acts, a)
			}
		}
	})
	for _, a := range acts {
		m.act(a)
	}
}

// act does what somebody else does, on the store itself. m.mu is free: a child may be played by it.
func (m *insideLife) act(a insideAct) {
	note := func(did bool, err error) {
		m.locked(func() {
			m.say("%s (number %d): %s, child %d: done %v, %v", a.point, a.nth, a.what, a.kid, did, err)
			if did {
				m.count[a.what]++
				m.count["somebody acted "+string(a.point)]++
				if m.atWork {
					m.count[insideBesideCharge]++
				}
			}
		})
	}
	switch a.what {
	case insideDeath:
		if m.host == nil && m.st.Forget == nil {
			return
		}
		m.locked(func() { m.hasDied = true })
		if m.host != nil {
			m.host.Die()
		} else {
			m.process.kill()
		}
		note(true, nil)
		return
	case insideCancel:
		err := m.st.Cancel(m.id)
		m.locked(func() { m.isCancelled = m.isCancelled || err == nil })
		note(err == nil, err)
		m.holdRefusal(a, m.id, err)
		return
	}
	n, v, ok := m.kidFor(a)
	if !ok {
		note(false, nil)
		return
	}
	if m.host != nil && (a.what == insideReset || a.what == insideResetPlay) { // a worker plays it
		m.resets(n, 1)
		err := m.host.Reset(v.Run, "ship#0")
		if err != nil {
			m.resets(n, -1)
		}
		note(err == nil, err)
		if now, verr := m.st.View(bg, v.Run); verr == nil && now.Attempt > v.Attempt && (errors.Is(err, workflow.ErrMisuse) || errors.Is(err, journal.ErrNotFound)) {
			return // somebody else reset it at the same moment, and its new attempt has not come to that call
		}
		m.holdRefusal(a, v.Run, err)
		return
	}
	switch a.what {
	case insideCancelKid:
		err := m.st.Cancel(v.Run)
		m.locked(func() { m.kids[n].isCancelled = m.kids[n].isCancelled || err == nil })
		note(err == nil, err)
		m.holdRefusal(a, v.Run, err)
	case insideSignal:
		err := m.signal(v.Run)
		note(err == nil, err)
		m.holdRefusal(a, v.Run, err)
	case insideReset:
		m.resets(n, 1)
		b, err := m.st.Begin(bg, journal.BeginRequest{Run: v.Run, Operator: true, Now: m.now()})
		if err == nil {
			if _, err = m.st.Reset(bg, v.Run, b.Lease, journal.ResetRequest{From: "ship#0", Now: m.now(), Inline: true}); err != nil {
				if _, serr := m.st.Settle(bg, b.Lease, journal.Settlement{Run: v.Run, Abandon: true, Now: m.now()}); serr != nil {
					m.Error(serr)
				}
			}
		}
		if err != nil {
			m.resets(n, -1)
		}
		note(err == nil, err)
		m.holdRefusal(a, v.Run, err)
	case insideResetPlay:
		var before int
		m.locked(func() { before = m.kids[n].shipped })
		m.resets(n, 1)
		_, err := workflow.RunInline(bg, m.kid(), n, workflow.Store(m.st), workflow.Clock(m.st.Clock), workflow.RunIDOf(v.Run), workflow.ResetFrom("ship#0"))
		did := false
		m.locked(func() { did = m.kids[n].shipped > before })
		if !did {
			m.resets(n, -1)
		}
		note(did, err)
		if !did {
			m.holdRefusal(a, v.Run, err)
		}
	}
}

// holdRefusal holds an act that was refused to the reasons there are: the run ended, somebody else has it, and of a
// reset of a child alone that the order took its end, or the end of the whole group.
func (m *insideLife) holdRefusal(a insideAct, run workflow.RunID, err error) {
	if err == nil {
		return
	}
	isReset := a.what == insideReset || a.what == insideResetPlay
	order, oerr := m.st.View(bg, m.id)
	if errors.Is(oerr, journal.ErrNotFound) && run == m.id && errors.Is(err, journal.ErrNotFound) { // it has not begun
		return
	}
	v, verr := m.st.View(bg, run)
	if err := errors.Join(oerr, verr); err != nil {
		m.Error(err)
		return
	}
	switch {
	case errors.Is(err, workflow.ErrRunEnded) && v.Status.Ended():
	case isReset && errors.Is(err, journal.ErrLeaseLost):
	case isReset && errors.Is(err, workflow.ErrMisuse) && (order.Status.Stopped() || tookEnd(order, run) || m.groupEnded(order)):
	default:
		m.locked(func() {
			m.lie("an act is refused, and nothing stands against it", "%s, run %s, which is %s: %v", a.what, run, v.Status, err)
		})
	}
}

// tookEnd reports whether a wait of the order took an end of the child.
func tookEnd(order journal.View, child workflow.RunID) bool {
	return slices.ContainsFunc(order.Records, func(r journal.Record) bool {
		return r.Kind == journal.KindSignal && strings.Contains(r.DeliveryID, string(child)) &&
			slices.ContainsFunc(order.Records, func(by journal.Record) bool { return by.Took == r.Key })
	})
}

// groupEnded reports whether every child has come to an end: the group closed then.
func (m *insideLife) groupEnded(order journal.View) bool {
	all := m.children()
	for n := range all {
		if !all[n].Status.Stopped() {
			return false
		}
	}
	return len(order.Children) == len(m.kids)
}

func (m *insideLife) resets(n, by int) { m.locked(func() { m.kids[n].resets += by }) }

func (m *insideLife) now() time.Time {
	if m.st.Clock == nil {
		return time.Now()
	}
	return m.st.Clock.Now()
}

func (m *insideLife) signal(run workflow.RunID) error {
	_, err := m.st.Deliver(bg, run, journal.Record{ID: insideGo.Name(), Output: []byte(`"go"`), DeliveryID: "go", At: m.now()})
	return err
}

// children are the runs of the children there are, by the input of each.
func (m *insideLife) children() map[int]journal.View {
	out := map[int]journal.View{}
	v, err := m.st.View(bg, m.id)
	if errors.Is(err, journal.ErrNotFound) {
		return out
	}
	if err != nil {
		m.Error(err)
		return out
	}
	for _, l := range v.Children {
		kid, err := m.st.View(bg, l.Run)
		if err != nil {
			m.Error(err)
			continue
		}
		var n int
		if _, err := fmt.Sscan(string(kid.Input), &n); err != nil {
			m.Error(err)
			continue
		}
		out[n] = kid
	}
	return out
}

// kidFor is the child that the act can be done to, the one that it names if that is one.
func (m *insideLife) kidFor(a insideAct) (int, journal.View, bool) {
	all := m.children()
	for i := range m.kids {
		n := (a.kid + i) % len(m.kids)
		v, ok := all[n]
		switch {
		case !ok:
		case (a.what == insideReset || a.what == insideResetPlay) && v.Status == journal.RunFailed,
			a.what == insideCancelKid && !v.Status.Stopped(),
			a.what == insideSignal && v.Status == journal.RunWaiting:
			return n, v, true
		}
	}
	return 0, journal.View{}, false
}

// play runs the order to its end, woken only when it waits for a child that waits for its signal.
func (m *insideLife) play(grace time.Duration) {
	fl := m.flow()
	for range 40 {
		process := &dyingStore{InlineStore: m.st.InlineStore, left: 1 << 30}
		m.locked(func() { m.process = process })
		_, err := workflow.RunInline(bg, fl, "", workflow.Store(&insideStore{process, m}), workflow.Clock(m.st.Clock), workflow.RunIDOf(m.id), workflow.Grace(grace))
		if process.isDead() {
			m.st.Forget() // its holds end with it
		}
		goesOn := false
		m.locked(func() { goesOn = m.goesOn(err) })
		if !goesOn {
			return
		}
		if errors.Is(err, workflow.ErrWaiting) {
			m.wakeChildren()
		}
	}
	m.locked(func() { m.lie("an order comes to no end", "%d charges, children %+v", m.charged, m.kids) })
}

// playByWorkers starts the order, and looks at it now and then until it ended.
func (m *insideLife) playByWorkers() {
	fl := m.flow()
	id, err := m.host.Start(fl)
	if err != nil {
		m.Fatal(err)
	}
	m.id = id
	if err := m.host.Work(fl, m.kid()); err != nil {
		m.Fatal(err)
	}
	for tick := range 60 {
		<-time.After(insideTick)
		v, err := m.st.View(bg, m.id)
		if err != nil {
			m.Fatal(err)
		}
		isOver := v.Status.Stopped()
		m.locked(func() {
			switch isOver = isOver || m.fault != ""; {
			case m.fault != "" || !isOver:
			case v.Status == journal.RunDone:
				m.holdEnd()
				m.count[insideDone]++
			case v.Status != journal.RunCancelled || !m.isCancelled:
				m.lie("an order ends on an error that nothing in it made", "it is %s: %+v", v.Status, v.Err)
			}
		})
		if isOver {
			return
		}
		if !m.naps || tick > 2 { // one that still waits keeps the group open, so a failed one may be reset alone
			m.wakeChildren()
		}
	}
	m.locked(func() { m.lie("an order comes to no end", "%d charges, children %+v", m.charged, m.kids) })
}

// wakeChildren sends each child that waits its signal.
func (m *insideLife) wakeChildren() {
	for _, v := range m.children() {
		if v.Status == journal.RunWaiting {
			// a worker may end the child meanwhile
			if err := m.signal(v.Run); err != nil && (m.host == nil || !errors.Is(err, workflow.ErrRunEnded)) {
				m.Error(err)
			}
		}
	}
}

// goesOn holds how a pass ended. m.mu is held.
func (m *insideLife) goesOn(err error) bool {
	m.say("the pass ends: %v", err)
	switch {
	case m.fault != "":
		return false
	case err == nil:
		m.holdEnd()
		m.count[insideDone]++
		return false
	case errors.Is(err, journal.ErrWithdrawn):
		m.count[insideWithdrawn]++
		return true
	case m.isCancelled && (errors.Is(err, workflow.ErrCancelled) || errors.Is(err, workflow.ErrRunEnded)):
		return false
	case errors.Is(err, workflow.ErrWaiting), errors.Is(err, errDied):
		return true
	case errors.Is(err, journal.ErrLeaseLost) && (m.hasDied || m.isCancelled || m.wasReset()): // the child that it called was somebody's
		return true
	}
	m.lie("an order ends on an error that nothing in it made", "%v", err)
	return false
}

func (m *insideLife) wasReset() bool {
	return slices.ContainsFunc(m.kids, func(k insideKid) bool { return k.resets > 0 })
}

// holdEnd holds an order that is done to what was done. m.mu is held.
func (m *insideLife) holdEnd() {
	if m.charged < 1 || m.charged > 1 && !m.hasDied {
		m.lie("an order is done, and its charge was not made once", "%d times", m.charged)
	}
	for n := range m.looks {
		if times := m.looked[n]; times < 1 || times > 1 && !m.hasDied {
			m.lie("a call of the body was not made once", "look%d, %d times", n, times)
		}
	}
	all := m.children()
	for n, k := range m.kids {
		heard, ok := m.heard[n]
		if !ok {
			m.lie("an order is done, and did not hear of a child", "child %d", n)
			continue
		}
		if k.shipped > 1+k.resets && !m.hasDied {
			m.lie("a child ships again, and nobody reset it", "child %d: %d times, %d resets", n, k.shipped, k.resets)
		}
		if v := all[n]; !k.isHeard(n, heard, v, m.isCancelled) {
			m.lie("what an order heard of a child is not what the child came to", "child %d, shipped %d times: heard %+v, and it is %s", n, k.shipped, heard, v.Status)
		}
	}
}

// insideStore lets somebody act around each call that a pass makes.
type insideStore struct {
	journal.InlineStore
	m *insideLife
}

func (s *insideStore) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	s.m.at(BeforeBegin)
	b, err := s.InlineStore.Begin(ctx, req)
	s.m.at(AfterBegin)
	return b, err
}

func (s *insideStore) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	snap, err := s.InlineStore.Snapshot(ctx, run)
	s.m.at(AfterRead)
	return snap, err
}

func (s *insideStore) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	s.m.at(BeforePut)
	err := s.InlineStore.Put(ctx, run, l, recs...)
	s.m.at(AfterPut)
	return err
}

func (s *insideStore) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	s.m.at(BeforeSettle)
	out, err := s.InlineStore.Settle(ctx, l, set)
	s.m.at(AfterSettle)
	return out, err
}

// isHeard reports whether the order heard the last end of the child. An order that is done cancels its failed
// children, with the error kept: such a one is told from one that an operator cancelled by what it shipped.
func (k insideKid) isHeard(n int, heard workflow.ChildResult[string], v journal.View, orderCancelled bool) bool {
	switch heard.Status {
	case workflow.StatusDone:
		return v.Status == journal.RunDone && k.shipped > 0 && heard.Out == parcelOf(k.shipped, n)
	case workflow.StatusFailed:
		return v.Status == journal.RunCancelled && v.Err != nil && k.fails && k.shipped == 1
	}
	return v.Status == journal.RunCancelled && (k.isCancelled || orderCancelled) && string(heard.Status) == string(v.Status)
}

func parcelOf(shipped, n int) string { return fmt.Sprintf("parcel %d of child %d", shipped, n) }
