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

// Overtime is a store, and the clock of a RunInline over it, for children that stop after their call timed out. Here a child runs
// inside the pass of its parent, so its end is kept back until that pass is over: for the
// parent the child still runs, and its time is up.
type Overtime struct {
	journal.InlineStore
	slow map[workflow.RunID]time.Duration // the children whose end is kept back, and the time of their Call
	kept []keptEnd
	late time.Duration // how far the clock of the parent is ahead, past the time of the call
}

type keptEnd struct {
	lease journal.Lease
	set   journal.Settlement
}

// CallTime is the time that a Call of a slow child gets. One that has slow children of its
// own gets longerTime, or its time would be over with theirs.
const (
	CallTime   = time.Hour
	longerTime = 8 * CallTime
)

// NewOvertime is that store over another one.
func NewOvertime(st journal.InlineStore) *Overtime {
	return &Overtime{InlineStore: st, slow: map[workflow.RunID]time.Duration{}}
}

// KeepBack is called by the body of a child whose end is to come too late for its Call,
// which has this time.
func (o *Overtime) KeepBack(ctx workflow.Ctx, callTime time.Duration) {
	o.slow[workflow.Info(ctx).Ref.ID] = callTime
}

// Now is the time of the pass. The time of the call is over for as long as the call has not
// failed.
func (o *Overtime) Now() time.Time {
	return time.Now().Add(o.late)
}

func (*Overtime) NewTimer(d time.Duration) clock.Timer { return clock.Real{}.NewTimer(d) }

func (o *Overtime) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	ends := slices.Contains([]journal.RunStatus{journal.RunDone, journal.RunFailed, journal.RunCancelled}, s.Status)
	callTime, isSlow := o.slow[s.Run]
	if !isSlow || !ends || s.Continue != nil || s.Abandon {
		return o.InlineStore.Settle(ctx, l, s)
	}
	delete(o.slow, s.Run)
	o.kept, o.late = append(o.kept, keptEnd{l, s}), 2*callTime
	return nil, nil
}

// Begin refuses an operator a child that still runs: its call only asks it to stop.
func (o *Overtime) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Operator && slices.ContainsFunc(o.kept, func(k keptEnd) bool { return k.set.Run == req.Run }) {
		return journal.Begun{}, workflow.ErrNotFound
	}
	return o.InlineStore.Begin(ctx, req)
}

func (o *Overtime) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	recs = slices.Clone(recs)
	for i, r := range recs {
		if o.late > 0 && r.Kind == journal.KindCall && r.Status == journal.StatusFailed {
			o.late = 0
			recs[i].Ended = time.Now()
		}
	}
	return o.InlineStore.Put(ctx, run, l, recs...)
}

// Stop lets the children stop now, as they were asked to, and returns how each ended. It is
// called when the pass of the parent is over.
func (o *Overtime) Stop() (ended []journal.RunStatus, err error) {
	for _, k := range o.kept {
		if k.set.Status != journal.RunDone {
			k.set.Status = journal.RunCancelled
		}
		k.set.Now = time.Now()
		if _, err := o.InlineStore.Settle(bg, k.lease, k.set); err != nil {
			return nil, err
		}
		ended = append(ended, k.set.Status)
	}
	o.forget()
	return ended, nil
}

func (m *wordLife) stop() {
	ended, err := m.over.Stop()
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, status := range ended {
		m.count["a child stopped after its call timed out"]++
		m.say("a child stops, %s, after its call timed out", status)
	}
}

func (o *Overtime) forget() { o.slow, o.kept, o.late = map[workflow.RunID]time.Duration{}, nil, 0 }

// callOvertime are the options of a call whose child stops after the call timed out, and
// after what the parent does then.
func (m *wordLife) callOvertime(at place, s wordStep) []workflow.ChildOption {
	path := at.at(s.id)
	delete(m.slow, path)
	if s.what != stepOvertime || s.slowOnce && at.attempt > 1 {
		return nil
	}
	m.slow[path] = longerTime
	if at.path != "" {
		m.slow[path] = CallTime
	}
	m.doubt(path, "a call that timed out")
	return []workflow.ChildOption{workflow.Timeout(m.slow[path])}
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
