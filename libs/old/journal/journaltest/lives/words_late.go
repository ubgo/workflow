package lives

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What the old release of an action said of itself, and the new one does not.
const (
	promiseKeyed   = "sends its key"
	promiseReads   = "only reads"
	promiseNothing = "has no effect"
)

var isOver = workflow.NewSignal[string]("over")

// straggler is a child that does nothing but take its time.
var straggler = workflow.Define("straggler", func(ctx workflow.Ctx, _ string) (string, error) {
	return workflow.Wait(ctx, "over", isOver)
}, workflow.Accepts(isOver))

// leaveStraggler starts a child that nobody waits for. Its end comes when the attempt or the
// generation that started it may be history.
func (m *wordLife) leaveStraggler(ctx workflow.Ctx, path string, s wordStep) error {
	m.doubt(path, "a child that still runs")
	_, err := workflow.Spawn(ctx, s.id, straggler, []string{s.id}, workflow.Detach(), workflow.ReportEach())
	return err
}

// stragglers are those that still run, below the order at any depth.
func (m *wordLife) stragglers() (out []journal.View) {
	seen := map[workflow.RunID]bool{}
	var walk func(workflow.RunID)
	walk = func(id workflow.RunID) {
		v, err := m.read(id)
		if errors.Is(err, journal.ErrNotFound) || seen[id] {
			return
		}
		if err != nil {
			m.Fatal(err, m.log)
		}
		seen[id] = true
		if (v.Flow == straggler.Name() || m.isParked(id)) && v.Status == journal.RunWaiting {
			out = append(out, v)
		}
		links := slices.Clone(v.Children)
		for _, s := range v.Past {
			links = append(links, s.Children...)
		}
		for _, l := range links {
			walk(l.Run)
		}
	}
	walk(m.id)
	return out
}

// noEnd says what a life that comes to no end stands at: who still runs and for what it waits, and the last of
// what happened.
func (m *wordLife) noEnd() string {
	say := "the children that still run come to no end: " + m.top.String()
	for _, v := range m.stragglers() {
		say += fmt.Sprintf("\n  %s, run %s, is %s: waits %+v, due %v, %d calls saved", v.Flow, v.Run, v.Status, v.Waits, v.DueAt, len(v.Records))
	}
	return say + "\nthe last of it:\n" + strings.Join(m.log[max(0, len(m.log)-20):], "\n")
}

// endStragglers lets them end, each of which tells the run that started it.
func (m *wordLife) endStragglers() {
	for _, v := range m.stragglers() {
		if m.isParked(v.Run) {
			if m.late.isNext(m, v) || m.late == nil && m.deaths.Intn(2) == 0 { // or this one waits on
				m.goOn(v)
			}
			continue
		}
		over := journal.Record{ID: isOver.Name(), Output: []byte(`"now"`), DeliveryID: "over", At: time.Now()}
		if _, err := m.st.Deliver(bg, v.Run, over); err != nil {
			m.Fatal(err, m.log)
		}
		if _, err := workflow.RunInline(bg, straggler, m.inputOf(v), workflow.Store(m.st), workflow.RunIDOf(v.Run)); err != nil {
			m.Fatal(err, m.log)
		}
		m.count["a child ended late"]++
		m.say("a straggler ends")
	}
}

func (m *wordLife) inputOf(v journal.View) string { return string(v.Input[1 : len(v.Input)-1]) }

// changedAct is an action whose promise a release takes back. The old release did what it
// said: it only looked, or it sent its key. The new one charges without a key.
func (m *wordLife) changedAct(at place, s wordStep) workflow.Action[string, string] {
	path := at.at(s.id)
	c := charge{path: path, run: at.run, what: s.what, desk: s.id, gen: at.gen, try: at.attempt}
	if m.released[path] {
		return bankAct{name: s.what, provider: provider{false, func(context.Context, string) (string, error) { return m.ask(c) }}}
	}
	return bankAct{name: s.what, promise: s.promise, provider: provider{s.promise == promiseKeyed, func(ctx context.Context, _ string) (string, error) {
		m.released[path] = true
		m.doubt(path, "a promise that changed") // what the old release did is no longer sure
		m.count["a promise changed"]++
		m.say("  %s %s: the old release, which %s", s.what, path, s.promise)
		if s.promise == promiseKeyed {
			c.key = callKey(ctx)
			return m.ask(c)
		}
		return "", errors.New("the page did not load")
	}}}
}
