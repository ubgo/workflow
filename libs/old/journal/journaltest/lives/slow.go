package lives

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// SlowPoint is where a pass is slow in the life of SlowBranches.
type SlowPoint string

// The places of a pass where code of the host, or of a branch, takes its time.
const (
	SlowNowhere  SlowPoint = "nothing"
	SlowOpen     SlowPoint = "the codec that opens"
	SlowSeal     SlowPoint = "the codec that seals"
	SlowRead     SlowPoint = "the store that reads"
	SlowObserver SlowPoint = "an Observer"
	SlowAction   SlowPoint = "an action"
	SlowBranch   SlowPoint = "the code of a branch"
	SlowSave     SlowPoint = "the store that saves"
	SlowClock    SlowPoint = "the clock"
)

// SlowPoints are those that a pass comes to without its lock. They may be slow in a synctest
// bubble, where no time passes while a goroutine waits for a lock.
func SlowPoints() []SlowPoint {
	return []SlowPoint{SlowNowhere, SlowOpen, SlowRead, SlowObserver, SlowAction, SlowBranch}
}

// SlowLockedPoints are those that hold the lock of the pass meanwhile, now and then: they need real time.
func SlowLockedPoints() []SlowPoint { return []SlowPoint{SlowSave, SlowClock, SlowSeal} }

// How a step of a branch goes before it works.
const (
	stepWorks   = "works"
	stepRetries = "fails"
	stepSnoozes = "snoozes"
)

// slowStep is one call of a branch.
type slowStep struct {
	id, how string
	isRun   bool // a Run, else a Do
	before  int  // how many tries do not work
	pause   time.Duration
}

// slowLife is one life of a run with branches, of which one point is slow.
type slowLife struct {
	testing.TB
	st       journal.InlineStore
	clk      *clock.Fake
	grace    time.Duration
	point    SlowPoint
	from, to int // which times the point is slow
	takes    time.Duration
	branches [][]slowStep
	early    bool // the signal comes while the branch is at work, else when the run waits for nothing else
	isTimed  bool // the body waits a day for it: the tries of a branch come to 90 minutes at most
	over     chan struct{}

	mu     sync.Mutex // guards all below: branches meet there, and one that a pass left behind
	times  int        // how often the pass came to the point
	tries  map[string]int
	worked map[string]int
	heard  bool // the last step of the first branch worked: the signal may come
	isSent bool
	log    []string
	fault  string
	how    string
	count  map[string]int
}

// SlowBranches is the life of a run whose body waits for a signal beside one to three branches,
// and then makes a new call. The steps of a branch work, or are tried again, or snooze. One
// point of its passes is slow now and then, for half a grace, for two or for ten. Each step works
// once, the signal comes only after the work of a branch that brings it, and the run comes to
// its end with nobody's help.
func SlowBranches(t testing.TB, st journal.InlineStore, run workflow.RunID, seed int64, grace time.Duration, points []SlowPoint) Life {
	r := rand.New(rand.NewSource(seed))
	m := &slowLife{
		TB: t, st: st, clk: clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)), grace: grace,
		point: points[int(seed)%len(points)], from: 1 + r.Intn(8), takes: pick(r, grace/2, 2*grace, 10*grace),
		early: r.Intn(2) == 0, over: make(chan struct{}),
		tries: map[string]int{}, worked: map[string]int{}, count: map[string]int{},
	}
	defer close(m.over)
	m.to = m.from + r.Intn(3)
	m.isTimed = m.early && r.Intn(2) == 0
	for b := range 1 + r.Intn(3) {
		var steps []slowStep
		for i := range 1 + r.Intn(3) {
			s := slowStep{id: fmt.Sprintf("b%d-%d", b, i), how: pick(r, stepWorks, stepRetries, stepSnoozes), isRun: r.Intn(2) == 0}
			if s.how != stepWorks {
				s.before, s.pause = 1+r.Intn(2), pick(r, 0, time.Millisecond, time.Second, 10*time.Minute)
			}
			steps = append(steps, s)
		}
		m.branches = append(m.branches, steps)
	}
	m.say("seed %d: %s is slow from the %d. time to the %d., for %v of a grace of %v; branches %+v; the signal comes early %v; the wait has a time %v",
		seed, m.point, m.from, m.to, m.takes, grace, m.branches, m.early, m.isTimed)
	m.play(run)
	m.mu.Lock() // a branch that was left behind may still be at work
	defer m.mu.Unlock()
	life := Life{Log: slices.Clone(m.log), Count: m.count}
	if m.fault != "" {
		m.count[m.fault]++
		life.Faults = map[string]string{m.fault: m.how + "\n" + strings.Join(m.log, "\n")}
	}
	return life
}

const (
	stoppedAsChanged = "a branch computed for longer than the grace: the run stopped as changed, and went on"
	leftAndBack      = "a run was due again with no call between two tries"
	waitedAlone      = "the run waited for its signal alone"
)

// SlowStories are what some life of a thousand must have come to, for the points that are played.
func SlowStories(points []SlowPoint) []string {
	out := []string{"a call between two tries beside the wait", waitedAlone}
	for _, p := range points {
		if p != SlowNowhere {
			out = append(out, slowFor(p))
		}
		if p == SlowBranch {
			out = append(out, stoppedAsChanged)
		}
	}
	return out
}

func slowFor(p SlowPoint) string { return string(p) + " took longer than the grace" }

// say adds a line to the log. lie is the first fault of the life. Both are called with m.mu held, or
// before anything runs.
func (m *slowLife) say(format string, a ...any) { m.log = append(m.log, fmt.Sprintf(format, a...)) }

func (m *slowLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

func (m *slowLife) locked(do func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	do()
}

// at is called at each point of a pass, and lets time go by at the slow one.
func (m *slowLife) at(p SlowPoint) {
	if p != m.point {
		return
	}
	isSlow := false
	m.locked(func() {
		m.times++
		if isSlow = m.times >= m.from && m.times <= m.to; isSlow {
			m.say("  %s is slow", p)
			if m.takes > m.grace {
				m.count[slowFor(p)]++
			}
		}
	})
	if !isSlow {
		return
	}
	over := time.NewTimer(m.takes)
	defer over.Stop()
	select {
	case <-over.C:
	case <-m.over: // the life is over, and nobody waits for a branch that was left behind
	}
}

func (m *slowLife) flow() workflow.Flow[string, string] {
	return workflow.Define("slow-branches", func(ctx workflow.Ctx, _ string) (string, error) {
		var futures []*workflow.Future[string]
		for b, steps := range m.branches {
			futures = append(futures, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
				for i, s := range steps {
					m.at(SlowBranch)
					if err := m.step(ctx, s, b == 0 && i == len(steps)-1); err != nil {
						return "", err
					}
				}
				return "", nil
			}))
		}
		var opts []workflow.WaitOption
		if m.isTimed {
			opts = append(opts, workflow.Timeout(24*time.Hour))
		}
		if _, err := workflow.Wait(ctx, "word", isYes, opts...); err != nil {
			return "", err
		}
		if err := m.step(ctx, slowStep{id: "after", how: stepWorks}, false); err != nil {
			return "", err
		}
		for _, f := range futures {
			if _, err := f.Get(ctx); err != nil {
				return "", err
			}
		}
		return "done", m.step(ctx, slowStep{id: "last", how: stepWorks, isRun: true}, false)
	}, workflow.Accepts(isYes))
}

// step makes the call of a step. brings says that the signal comes only once it worked.
func (m *slowLife) step(ctx workflow.Ctx, s slowStep, brings bool) error {
	act := func(context.Context) (string, error) {
		m.at(SlowAction)
		m.mu.Lock()
		defer m.mu.Unlock()
		m.tries[s.id]++
		n := m.tries[s.id]
		switch {
		case n <= s.before && s.how == stepSnoozes:
			m.say("  %s snoozes", s.id)
			return "", workflow.Snooze(s.pause)
		case n <= s.before:
			m.say("  %s fails", s.id)
			return "", errors.New("the bank is away")
		}
		m.say("  %s works", s.id)
		if m.worked[s.id]++; m.worked[s.id] > 1 {
			m.lie("a call that worked is made again", "%s, beside slow branches", s.id)
		}
		if m.heard = m.heard || brings; brings && m.early {
			m.send(workflow.Info(ctx).Ref.ID)
		}
		return s.id, nil
	}
	retry := workflow.Retry(workflow.RetryPolicy{Attempts: 1 + max(s.before, 1), Initial: s.pause})
	var got string
	var err error
	if s.isRun {
		got, err = workflow.Run(ctx, s.id, act, retry)
	} else {
		pay := bankAct{name: "charge-" + s.id, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
			_ = callKey(ctx)
			return act(ctx)
		}}}
		got, err = workflow.Do(ctx, s.id, pay, "", retry)
	}
	if err == nil && got != s.id {
		m.locked(func() { m.lie("a call beside slow branches hears another answer", "%s: %q", s.id, got) })
	}
	return err
}

// send delivers the signal. m.mu is held.
func (m *slowLife) send(run workflow.RunID) {
	m.isSent = true
	rec := journal.Record{ID: isYes.Name(), Output: []byte(`"go"`), DeliveryID: "word", At: m.clk.Now()}
	if _, err := m.st.Deliver(bg, run, rec); err != nil {
		m.Error(err)
	}
	m.say("  the signal comes")
}

// play runs the run to its end, woken only by its time and by its signal.
func (m *slowLife) play(run workflow.RunID) {
	fl := m.flow()
	st := journal.WithCodec(&slowStore{m.st, m}, slowCodec{m})
	for range 60 {
		_, err := workflow.RunInline(bg, fl, "", workflow.Store(st), workflow.Clock(slowClock{m.clk, m}), workflow.RunIDOf(run),
			workflow.Grace(m.grace), workflow.Observe(func(workflow.Observed) { m.at(SlowObserver) }))
		v, errView := m.st.View(bg, run)
		if errView != nil {
			m.Error(errView) // no Fatal: lives are played in goroutines of their own
			return
		}
		goesOn := false
		m.locked(func() { goesOn = m.goesOn(v, err) })
		if !goesOn {
			return
		}
	}
	m.locked(func() { m.lie("a run with slow branches comes to no end", "%d tries of its steps", len(m.tries)) })
}

// goesOn holds how RunInline ended, and does what makes the run go on. m.mu is held.
func (m *slowLife) goesOn(v journal.View, err error) bool {
	switch {
	case m.fault != "":
		return false
	case err == nil:
		for _, steps := range m.branches {
			for _, s := range steps {
				if m.worked[s.id] != 1 || m.tries[s.id] != s.before+1 {
					m.lie("the run is done, and a step of a branch is not as it should be", "%+v: %d tries, worked %d times", s, m.tries[s.id], m.worked[s.id])
				}
			}
		}
		return false
	case errors.Is(err, workflow.ErrChanged):
		if m.point != SlowBranch || m.takes < m.grace {
			m.lie("a run stops as changed, and only its host was slow", "%s: %v", m.point, err)
			return false
		}
		m.count[stoppedAsChanged]++
		m.say("stopped as changed; it is run again")
		return true
	case !errors.Is(err, workflow.ErrWaiting):
		m.lie("a run with slow branches ends on an error", "%v", err)
		return false
	case !v.DueAt.IsZero():
		m.count[leftAndBack]++
		m.say("due again at %v", v.DueAt)
		m.clk.Set(v.DueAt)
		return true
	case !m.heard:
		m.lie("a run waits for its signal alone, and the work that brings it is not done", "%+v; tries %v", v.Waits, m.tries)
		return false
	case m.isSent:
		m.lie("a run waits for a signal that is there", "%+v", v.Waits)
		return false
	}
	m.count[waitedAlone]++
	m.send(v.Run)
	return true
}

// slowStore holds each end of a pass to the history: no call is left between two tries with
// nobody to make the next one.
type slowStore struct {
	journal.InlineStore
	m *slowLife
}

func (s *slowStore) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	s.m.at(SlowRead)
	return s.InlineStore.Snapshot(ctx, run)
}

func (s *slowStore) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	s.m.at(SlowSave)
	return s.InlineStore.Put(ctx, run, l, recs...)
}

func (s *slowStore) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	if set.Status == journal.RunWaiting {
		v, err := s.InlineStore.View(ctx, set.Run)
		if err != nil {
			return nil, err
		}
		s.m.locked(func() { s.m.holdWaits(v, set) })
	}
	return s.InlineStore.Settle(ctx, l, set)
}

// holdWaits holds what a pass parks on. m.mu is held.
func (m *slowLife) holdWaits(v journal.View, set journal.Settlement) {
	for _, r := range v.Records {
		if r.Status != journal.StatusRetry && r.Status != journal.StatusSnooze {
			continue
		}
		m.count["a call between two tries beside the wait"]++
		i := slices.IndexFunc(set.Waits, func(w journal.Waiting) bool { return w.Key == r.Key })
		switch {
		case i < 0 || set.Waits[i].Until.IsZero():
			m.lie("a pass parks and forgets the next try of a call", "%s is %s: the run waits for %+v, due at %v", r.Key, r.Status, set.Waits, set.DueAt)
		case set.DueAt.IsZero() || set.DueAt.After(set.Waits[i].Until):
			m.lie("a run is due later than the next try of a call", "%s at %v: the run is due at %v", r.Key, set.Waits[i].Until, set.DueAt)
		}
	}
}

// slowClock is the clock of the host. It can be moved, so RunInline waits for nothing itself.
type slowClock struct {
	*clock.Fake
	m *slowLife
}

func (c slowClock) Now() time.Time {
	c.m.at(SlowClock)
	return c.Fake.Now()
}

// slowCodec is JSON behind a key service.
type slowCodec struct{ m *slowLife }

func (slowCodec) Name() string { return "slow" }

func (c slowCodec) Marshal(_ context.Context, _ workflow.CodecInfo, v any) ([]byte, error) {
	c.m.at(SlowSeal)
	return json.Marshal(v)
}

func (c slowCodec) Unmarshal(_ context.Context, _ workflow.CodecInfo, b []byte, v any) error {
	c.m.at(SlowOpen)
	return json.Unmarshal(b, v)
}
