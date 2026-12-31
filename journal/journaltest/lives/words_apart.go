package lives

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// overtime is a store for children that stop after their call timed out. Here a child runs
// inside the pass of its parent, so its end is kept back until that pass is over: for the
// parent the child still runs, and its time is up.
type overtime struct {
	journal.InlineStore
	slow map[workflow.RunID]bool // the children whose end is kept back
	kept []keptEnd
	late bool // the clock of the parent is past the time of the call
}

type keptEnd struct {
	lease journal.Lease
	set   journal.Settlement
}

const callTime = time.Hour

// Now is the time of the pass. The time of the call is over for as long as the call has not
// failed.
func (o *overtime) Now() time.Time {
	if o.late {
		return time.Now().Add(2 * callTime)
	}
	return time.Now()
}

func (*overtime) NewTimer(d time.Duration) clock.Timer { return clock.Real{}.NewTimer(d) }

func (o *overtime) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	ends := slices.Contains([]journal.RunStatus{journal.RunDone, journal.RunFailed, journal.RunCancelled}, s.Status)
	if !o.slow[s.Run] || !ends || s.Continue != nil || s.Abandon {
		return o.InlineStore.Settle(ctx, l, s)
	}
	delete(o.slow, s.Run)
	o.kept, o.late = append(o.kept, keptEnd{l, s}), true
	return nil, nil
}

// Begin refuses an operator a child that still runs: its call only asks it to stop.
func (o *overtime) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Operator && slices.ContainsFunc(o.kept, func(k keptEnd) bool { return k.set.Run == req.Run }) {
		return journal.Begun{}, workflow.ErrNotFound
	}
	return o.InlineStore.Begin(ctx, req)
}

func (o *overtime) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	recs = slices.Clone(recs)
	for i, r := range recs {
		if o.late && r.Kind == journal.KindCall && r.Status == journal.StatusFailed {
			o.late = false
			recs[i].Ended = time.Now()
		}
	}
	return o.InlineStore.Put(ctx, run, l, recs...)
}

// stop lets the children stop now, as they were asked to.
func (m *wordLife) stop() {
	for _, k := range m.over.kept {
		if k.set.Status != journal.RunDone {
			k.set.Status = journal.RunCancelled
		}
		k.set.Now = time.Now()
		if _, err := m.st.Settle(bg, k.lease, k.set); err != nil {
			m.Fatal(err, m.log)
		}
		m.count["a child stopped after its call timed out"]++
		m.say("a child stops, %s, after its call timed out", k.set.Status)
	}
	m.over.forget()
}

func (o *overtime) forget() { o.slow, o.kept, o.late = map[workflow.RunID]bool{}, nil, false }

// callOvertime are the options of a call whose child stops after the call timed out, and
// after what the parent does then.
func (m *wordLife) callOvertime(at place, s wordStep) []workflow.ChildOption {
	path := at.at(s.id)
	m.slow[path] = s.what == stepOvertime && (!s.slowOnce || at.attempt == 1)
	if !m.slow[path] {
		return nil
	}
	m.doubt(path, "a call that timed out")
	return []workflow.ChildOption{workflow.Timeout(callTime)}
}

// changes reports whether the action of the step is another one in later attempts.
func (s wordStep) changes() bool { return s.what == stepReplaced || s.what == stepRenamed }

const newAction = "-new"

// actionNow is the action behind a call of the step, and the provider it asks. In attempts
// after the first it is the new one, but for a call that a reset kept.
func (m *wordLife) actionNow(at place, s wordStep, call, name string) (action, desk string) {
	desk = s.id
	if !s.changes() {
		return name, desk
	}
	isNew := at.attempt > 1
	v, err := m.read(at.run)
	if err != nil {
		m.Fatal(err, m.log)
	}
	if i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == call+"#0" }); i >= 0 {
		isNew = strings.HasSuffix(v.Records[i].Action, newAction)
	}
	if !isNew {
		return name, desk
	}
	m.count["an action changed"]++
	m.doubt(at.at(s.id), "an action that changed")
	if s.what == stepReplaced {
		desk += newAction
	}
	return name + newAction, desk
}

// pruneHeld prunes the history. What undo named before, to a person or as its own work, it
// names afterwards too: nothing was given back in between.
func (m *wordLife) pruneHeld() {
	if len(m.stragglers()) > 0 {
		m.prune()
		return
	}
	before, err := m.names()
	m.prune()
	if err != nil {
		return
	}
	after, err := m.names()
	if err != nil {
		m.lie("undo cannot plan after a prune", "%v", err)
		return
	}
	for _, name := range before {
		if c := (&charge{path: pathOf(name)}); !c.isNamed(after) {
			m.lie("after a prune undo no longer names what it did", "%s; it named %q, and now %q", name, before, after)
			return
		}
	}
}
