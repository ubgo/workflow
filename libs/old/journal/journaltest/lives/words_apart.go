package lives

import (
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// callTime is the time that a Call of a slow child gets. One that has slow children of its
// own gets longerTime, or its time would be over with theirs.
const (
	callTime   = time.Hour
	longerTime = 8 * callTime
)

// stop lets the slow children of the pass that is over stop.
func (m *wordLife) stop() {
	ended, err := m.over.Stop(bg)
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, status := range ended {
		m.count["a child stopped after its call timed out"]++
		m.say("a child stops, %s, after its call timed out", status)
	}
}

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
		m.slow[path] = callTime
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
		if c := (&charge{path: pathOf(name)}); !slices.Contains(after, name) && !c.isNamed(after) {
			m.lie("after a prune undo no longer names what it did", "%s; it named %q, and now %q", name, before, after)
			return
		}
	}
}
