package lives

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/update"
)

// The code that tells other runs something.
const (
	tellsInRun    = "a Run"
	tellsInAction = "an action"
	tellsInJob    = "a plain job"
)

// The ways to tell a run something. One run of a life is always told in one way.
const (
	byID       = "a Send by id"
	byKey      = "a Send by key"
	byStart    = "a Start with its signal"
	byKeyStart = "a Start with a key and its signal"
	byNoSignal = "a Start without a signal"
	byAsk      = "an Ask by id"
	byKeyAsk   = "an Ask by key"
)

var allTellers = []string{tellsInRun, tellsInAction, tellsInJob}
var allTells = []string{byID, byKey, byStart, byKeyStart, byNoSignal, byAsk, byKeyAsk}

// How a try ends after some of what it tells.
const (
	endsWell  = "it goes through"
	endsBadly = "it fails"
	endsDead  = "its process dies"
)

const (
	tellReset     = "the run that tells was reset"
	tellOrder     = "a later try tells in another order"
	tellShorter   = "a later try has a shorter list"
	tellTwice     = "a try tells one run the same twice"
	tellOneStart  = "a try makes one start twice, and hears that the run is there"
	tellEnded     = "a run that was told has ended, and is told again"
	tellEndedLate = "a run has ended before it was told"
)

// TellStories are what some life of a thousand must have come to.
func TellStories() []string {
	out := []string{tellReset, tellOrder, tellShorter, tellTwice, tellOneStart, tellEnded, tellEndedLate, "a process died"}
	for _, teller := range allTellers {
		out = append(out, teller+": "+endsBadly, teller+": "+endsDead)
	}
	return append(out, allTells...)
}

// listener is a run that is told something, or the runs that are started to be told.
type listener struct {
	name string
	way  string
	says string           // what it is told
	runs []workflow.RunID // those that have its name
}

// isStart reports whether the call that tells starts the run too.
func (l *listener) isStart() bool {
	return l.way == byStart || l.way == byKeyStart || l.way == byNoSignal
}

// told is what one call tells one listener, over all its tries.
type told struct {
	call, name string
}

// tellLife is one life of a call that tells several runs something, and runs again with its
// list in another order, or with a shorter one. It holds the library to one rule: however
// often the call runs, each run hears once what one try says once. Two equal starts of one
// try are one start, and the second says so.
type tellLife struct {
	testing.TB
	st      WordStore
	host    update.Asker
	r       *rand.Rand
	id      workflow.RunID
	teller  string
	all     []*listener
	dying   *dyingStore
	isOver  map[string]bool // by name: it was cancelled
	most    map[told]int    // how often the try that said it most often did
	started map[told]map[workflow.RunID]bool
	last    []string // the names that the try before told, in its order
	lastOf  string   // the call of that try
	tries   int
	log     []string
	fault   string
	how     string
	count   map[string]int
}

// Tells is the life that seed names of a call that tells several runs something. host keeps
// its runs in st and has no worker: what a run was told stays in its history.
func Tells(t testing.TB, st WordStore, host update.Asker, run workflow.RunID, seed int64) Life {
	r := rand.New(rand.NewSource(seed))
	m := &tellLife{
		TB: t, st: st, host: host, r: r, id: run, teller: pick(r, allTellers...),
		isOver: map[string]bool{}, most: map[told]int{}, started: map[told]map[workflow.RunID]bool{}, count: map[string]int{},
	}
	m.say("seed %d: %s tells", seed, m.teller)
	for i := range 2 + r.Intn(3) {
		l := &listener{name: fmt.Sprintf("%s-%d", run, i), way: pick(r, allTells...), says: pick(r, "lamp", "lamp", "chair")}
		m.say("  %s, by %s: %s", l.name, l.way, l.says)
		m.count[l.way]++
		if !l.isStart() {
			h, err := listens.Start(bg, host, l.name, workflow.Key(l.name), workflow.KeepKey())
			if err != nil {
				t.Fatal(err)
			}
			l.runs = append(l.runs, h.Ref().ID)
		}
		m.all = append(m.all, l)
	}
	m.play()
	if m.fault == "" && r.Intn(2) == 0 {
		from := "tell#0"
		if m.teller == tellsInJob {
			from = "~body"
		}
		m.say("a reset from %s", from)
		m.count[tellReset]++
		m.tries = 0
		m.play(workflow.ResetFrom(from))
	}
	life := Life{Log: m.log, Count: m.count}
	if m.fault != "" {
		m.count[m.fault]++
		life.Faults = map[string]string{m.fault: m.how + "\n" + strings.Join(m.log, "\n")}
	}
	return life
}

// listens is the flow of every run that is told something. No worker runs it.
var listens = workflow.Define("listens", func(ctx workflow.Ctx, _ string) (string, error) {
	return workflow.Wait(ctx, "told", isYes)
}, workflow.Accepts(isYes, isAsked))

// isAsked is the signal of an Ask.
var isAsked = workflow.NewSignal[update.Request[string]]("asked")

// errSent ends an Ask whose request the run has: nobody answers it here.
var errSent = errors.New("the request is sent")

// sentAsker is a host whose Ask waits for no reply.
type sentAsker struct {
	update.Asker
	sent context.CancelCauseFunc
}

func (a sentAsker) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	err := a.Asker.Deliver(ctx, to, d)
	if err == nil {
		a.sent(errSent)
	}
	return err
}

// asks asks the run what the listener is told.
func (m *tellLife) asks(ctx context.Context, l *listener, to workflow.RunRef) error {
	ctx, sent := context.WithCancelCause(ctx)
	defer sent(nil)
	_, err := update.Ask[string, string](ctx, sentAsker{m.host, sent}, to, isAsked, l.says)
	if errors.Is(err, errSent) {
		return nil
	}
	return err
}

func (m *tellLife) say(format string, a ...any) { m.log = append(m.log, fmt.Sprintf(format, a...)) }

func (m *tellLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

// flow is the run that tells.
func (m *tellLife) flow() workflow.Flow[string, string] {
	again := workflow.RetryPolicy{Attempts: 4}
	if m.teller == tellsInJob {
		return workflow.Define("tells-job", func(ctx workflow.Ctx, _ string) (string, error) { return m.tell(ctx, "") }, workflow.JobRetry(again))
	}
	return workflow.Define("tells", func(ctx workflow.Ctx, _ string) (string, error) {
		if m.teller == tellsInRun {
			return workflow.Run(ctx, "tell", func(ctx context.Context) (string, error) { return m.tell(ctx, "") }, workflow.Retry(again))
		}
		return workflow.Do(ctx, "tell", bankAct{name: "tell", provider: provider{true, m.tell}}, "", workflow.Retry(again))
	})
}

// play is one attempt of the run that tells, to its end, over the deaths of its processes.
func (m *tellLife) play(more ...workflow.InlineOption) {
	for range 10 {
		m.dying = &dyingStore{InlineStore: m.st.InlineStore, left: 1 << 30}
		opts := append(more, workflow.Store(m.dying), workflow.Clock(m.st.Clock), workflow.RunIDOf(m.id))
		_, err := workflow.RunInline(bg, m.flow(), "", opts...)
		m.hold()
		if !errors.Is(err, errDied) {
			if err != nil {
				m.Fatal(err, m.log)
			}
			return
		}
		m.count["a process died"]++
		m.st.Forget()
		more = nil // the body ran, so its reset was saved
		if m.fault != "" {
			return
		}
	}
	m.Fatal("the run dies for ever", m.log)
}

// list is what the next try tells, in its order.
func (m *tellLife) list() []*listener {
	out := slices.Clone(m.all)
	if m.r.Intn(3) > 0 {
		m.r.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	}
	if m.r.Intn(3) == 0 {
		out = out[1:]
	}
	if m.r.Intn(4) == 0 {
		m.count[tellTwice]++
		out = append(out, pick(m.r, out...))
	}
	return out
}

// tell is one try of the call.
func (m *tellLife) tell(ctx context.Context, _ string) (string, error) {
	call, list := callKey(ctx), m.list()
	m.tries++
	end, at := endsWell, len(list)
	if m.tries < 4 { // the last one that the policy allows goes through
		end = pick(m.r, endsWell, endsBadly, endsDead, endsDead)
	}
	if end != endsWell {
		at = m.r.Intn(len(list) + 1)
		m.count[m.teller+": "+end]++
	}
	m.say("try %d of %s", m.tries, call)
	m.notes(call, list)
	m.mayEnd()
	now := map[told]int{}
	for _, l := range list[:at] {
		if err := m.tells(ctx, call, l, now); err != nil {
			m.Fatal(err, m.log)
		}
	}
	m.say("  %s", end)
	switch end {
	case endsBadly:
		return "", errLost
	case endsDead:
		m.dying.kill()
		return "", errLost
	}
	return "told", nil
}

// notes counts how the list differs from the one of the try before.
func (m *tellLife) notes(call string, list []*listener) {
	var names []string
	for _, l := range list {
		if !slices.Contains(names, l.name) {
			names = append(names, l.name)
		}
	}
	if m.lastOf == call {
		both := func(in, of []string) []string {
			return slices.DeleteFunc(slices.Clone(in), func(n string) bool { return !slices.Contains(of, n) })
		}
		if !slices.Equal(both(names, m.last), both(m.last, names)) {
			m.count[tellOrder]++
		}
		if len(names) < len(m.last) {
			m.count[tellShorter]++
		}
	}
	m.last, m.lastOf = names, call
}

// mayEnd cancels one of those that are told now and then: nobody works on it, so it ends at once.
func (m *tellLife) mayEnd() {
	l := pick(m.r, m.all...)
	if m.r.Intn(5) > 0 || len(l.runs) == 0 || m.isOver[l.name] {
		return
	}
	m.isOver[l.name] = true
	m.say("  %s ends", l.name)
	for _, run := range l.runs {
		if err := m.st.Cancel(run); err != nil {
			m.Fatal(err, m.log)
		}
		if v := m.view(run); !v.Status.Ended() {
			m.Fatal("a queued run that was cancelled is ", v.Status, m.log)
		}
	}
}

func (m *tellLife) view(run workflow.RunID) journal.View {
	v, err := m.st.View(bg, run)
	if err != nil {
		m.Fatal(err, m.log)
	}
	return v
}

// tells tells one of them. now counts what this try said.
func (m *tellLife) tells(ctx context.Context, call string, l *listener, now map[told]int) error {
	var err error
	var h workflow.Handle[string]
	switch l.way {
	case byID:
		err = workflow.Send(ctx, m.host, workflow.RunRef{Flow: listens.Name(), ID: l.runs[0]}, isYes, l.says)
	case byKey:
		err = workflow.Send(ctx, m.host, workflow.RunRef{Flow: listens.Name(), Key: l.name}, isYes, l.says)
	case byStart:
		h, err = listens.Start(ctx, m.host, l.name, workflow.WithSignal(isYes, l.says))
	case byKeyStart:
		h, err = listens.Start(ctx, m.host, l.name, workflow.Key(l.name), workflow.KeepKey(), workflow.WithSignal(isYes, l.says))
		if errors.Is(err, workflow.ErrExists) && !errors.Is(err, workflow.ErrKeyConflict) {
			err = nil // the call was made before
		}
	case byAsk:
		err = m.asks(ctx, l, workflow.RunRef{Flow: listens.Name(), ID: l.runs[0]})
	case byKeyAsk:
		err = m.asks(ctx, l, workflow.RunRef{Flow: listens.Name(), Key: l.name})
	case byNoSignal:
		h, err = listens.Start(ctx, m.host, l.name)
	}
	m.say("  tells %s: %v", l.name, err)
	of := told{call, l.name}
	if now[of] > 0 && (l.way == byStart || l.way == byNoSignal) {
		if !errors.Is(err, workflow.ErrExists) || errors.Is(err, workflow.ErrKeyConflict) || !m.started[of][h.Ref().ID] {
			m.lie("a try makes one start twice, and is not told of the run that is there", "%s, by %s: %s, %v", l.name, l.way, h.Ref().ID, err)
		}
		m.count[tellOneStart]++
		return nil
	}
	isAsk := l.way == byAsk || l.way == byKeyAsk
	if isAsk && m.isOver[l.name] && errors.Is(err, update.ErrNoReply) { // it ended, and answers nobody
		return nil
	}
	if errors.Is(err, workflow.ErrRunEnded) && m.isOver[l.name] {
		if now[of] < m.most[of] {
			m.lie("a call that told a run something is refused when it runs again, since that run has ended", "%s, by %s", l.name, l.way)
		}
		m.count[tellEndedLate]++
		return nil
	}
	if err != nil {
		return err
	}
	if m.isOver[l.name] {
		m.count[tellEnded]++
	}
	if now[of]++; isAsk || l.isStart() {
		now[of] = 1 // two equal questions of one call are one request, and two equal starts one start
	}
	m.most[of] = max(m.most[of], now[of])
	if run := h.Ref().ID; run != "" {
		if m.started[of] == nil {
			m.started[of] = map[workflow.RunID]bool{}
		}
		m.started[of][run] = true
		if !slices.Contains(l.runs, run) {
			l.runs = append(l.runs, run)
		}
	}
	return nil
}

// hold holds every run to what it must have heard by now.
func (m *tellLife) hold() {
	for _, l := range m.all {
		want := 0
		for of, n := range m.most {
			if of.name != l.name {
				continue
			}
			want += n
			if runs := len(m.started[of]); (l.way == byStart || l.way == byNoSignal) && runs != n {
				m.lie("a call that runs again starts another number of runs than one try does", "%s: %d, want %d", l.name, runs, n)
			}
		}
		if len(l.runs) > 1 && l.way != byStart && l.way != byNoSignal {
			m.lie("a key that is kept names more than one run", "%s: %v", l.name, l.runs)
		}
		heard := 0
		for _, run := range l.runs {
			for _, r := range m.view(run).Records {
				if r.Kind != journal.KindSignal {
					continue
				}
				heard++
				var what string
				var asked update.Request[string]
				err := json.Unmarshal(r.Output, &what)
				if r.ID == isAsked.Name() {
					err = json.Unmarshal(r.Output, &asked)
					what = asked.Body
				}
				if err != nil || what != l.says {
					m.lie("a run hears what was said to another", "%s heard %s: %v", l.name, r.Output, err)
				}
			}
		}
		if l.way == byNoSignal {
			want = 0
		}
		switch {
		case heard > want:
			m.lie("a call that runs again tells a run the same once more", "%s, by %s, heard it %d times, want %d", l.name, l.way, heard, want)
		case heard < want:
			m.lie("a run was told something and has not got it", "%s, by %s, heard it %d times, want %d", l.name, l.way, heard, want)
		}
	}
}
