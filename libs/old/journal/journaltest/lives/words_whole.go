package lives

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// wholeStore is the store with all that its prunes deleted: a question asked of it is
// answered as if none had ever run.
type wholeStore struct {
	WordStore
	runs map[workflow.RunID]journal.View // each run of the order, as it was before the last prune
	past map[string]journal.Stretch      // each stretch that was there before some prune
}

func newWholeStore(st WordStore) *wholeStore {
	return &wholeStore{WordStore: st, runs: map[workflow.RunID]journal.View{}, past: map[string]journal.Stretch{}}
}

func idOfStretch(run workflow.RunID, s journal.Stretch) string {
	return fmt.Sprintf("%s %d %d", run, s.Generation, s.Attempt)
}

// View implements journal.InlineStore.
func (w *wholeStore) View(ctx context.Context, run workflow.RunID) (journal.View, error) {
	v, err := w.WordStore.View(ctx, run)
	if was, ok := w.runs[run]; ok && errors.Is(err, journal.ErrNotFound) {
		return was, nil
	}
	v.Past = slices.Clone(v.Past)
	for i, s := range v.Past {
		if was, ok := w.past[idOfStretch(run, s)]; ok && s.Pruned != nil {
			was.Continued = s.Continued
			v.Past[i] = was
		}
	}
	return v, err
}

func (w *wholeStore) read(run workflow.RunID) (journal.View, error) { return w.View(bg, run) }

// tree are the order and all runs below it, those that a prune deleted too.
func (w *wholeStore) tree(order workflow.RunID) (out []journal.View, err error) {
	seen := map[workflow.RunID]bool{}
	var walk func(workflow.RunID) error
	walk = func(id workflow.RunID) error {
		if seen[id] {
			return nil
		}
		seen[id] = true
		v, err := w.read(id)
		if errors.Is(err, journal.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		out = append(out, v)
		links := slices.Clone(v.Children)
		for _, s := range v.Past {
			links = append(links, s.Children...)
		}
		for _, l := range links {
			if err := walk(l.Run); err != nil {
				return err
			}
		}
		return nil
	}
	return out, walk(order)
}

// keep holds on to what a prune may delete now.
func (w *wholeStore) keep(order workflow.RunID) error {
	runs, err := w.tree(order)
	for _, v := range runs {
		w.runs[v.Run] = v
		for _, s := range v.Past {
			if s.Pruned == nil {
				w.past[idOfStretch(v.Run, s)] = s
			}
		}
	}
	return err
}

// holdPruned asks each question twice, of the pruned history and of the whole one. The
// answer of the pruned one is the same, or it is the more careful one.
func (m *wordLife) holdPruned() {
	if !m.pruned || m.fault != "" {
		return
	}
	runs, err := m.whole.tree(m.id)
	if err != nil {
		m.Fatal(err, m.log)
	}
	m.holdPrunedStandings()
	for _, v := range runs {
		if v.Status.Stopped() {
			m.holdPrunedPlans(v)
		}
	}
	if len(m.stragglers()) > 0 { // undo waits for them
		return
	}
	whole, err := m.namesOn(m.whole, nil)
	if err != nil {
		return
	}
	now, err := m.names()
	if err != nil { // it refuses all: careful enough
		return
	}
	for _, name := range whole {
		if c := (&charge{path: pathOf(name)}); !slices.Contains(now, name) && !c.isNamed(now) {
			m.lie("undo names less since a prune", "%s; it names %q, and with the whole history %q", name, now, whole)
		}
	}
	m.count["answers compared with those before a prune"]++
}

func (m *wordLife) holdPrunedStandings() {
	list := func(read journal.ReadRun) (out []journal.Standing) {
		if err := journal.Standings(read, m.id, func(s journal.Standing) error { out = append(out, s); return nil }); err != nil {
			m.Fatal(err, m.log)
		}
		return out
	}
	now, whole := list(m.read), list(m.whole.read)
	for _, s := range whole {
		if s.Word == journal.UndoneDone || s.Reached || s.Live || s.Gone {
			continue
		}
		if !slices.ContainsFunc(now, func(p journal.Standing) bool { return p.Word != journal.UndoneDone && speaksFor(p, s) }) {
			m.lie("Standings says less since a prune", "%s/%s of attempt %d; it says %s, and with the whole history %s",
				s.Path, s.Record.Key, s.Attempt, wordsOn(now), wordsOn(whole)+m.timesOf(s))
		}
	}
}

// timesOf are when the run of the standing was last at work, and when each call of the order was.
func (m *wordLife) timesOf(s journal.Standing) string {
	const layout = "15:04:05.000000"
	below, err := m.whole.read(s.Run)
	order, orderErr := m.whole.read(m.id)
	if err = errors.Join(err, orderErr); err != nil {
		return "; " + err.Error()
	}
	out := "; its run was last at work at " + below.LastPass.Format(layout)
	for _, past := range append(slices.Clone(order.Past), journal.Stretch{Attempt: order.Attempt, Generation: order.Generation, Records: order.Records}) {
		for _, r := range past.Records {
			out += fmt.Sprintf("; g%d/a%d/%s %s %s to %s", past.Generation, past.Attempt, r.Key, r.Status, r.Started.Format(layout), r.Ended.Format(layout))
		}
	}
	return out
}

// speaksFor reports whether p, of a history that was pruned, says of s that it stands or may.
func speaksFor(p, s journal.Standing) bool {
	if p.Run == s.Run && p.Generation == s.Generation && (p.Pruned || p.Record.Key == s.Record.Key && p.Attempt == s.Attempt) {
		return true
	}
	at, below := pathOf(p.Path), pathOf(s.Path)
	return (p.Pruned || p.Gone) && (below == at || isBelow(below, at))
}

// holdPrunedPlans compares what a reset of the run would do from each of its calls. A run
// below the order is asked as if it stood alone: its parent starts it again by the same rules.
func (m *wordLife) holdPrunedPlans(whole journal.View) {
	now, err := m.read(whole.Run)
	if errors.Is(err, journal.ErrNotFound) {
		return
	}
	if err != nil {
		m.Fatal(err, m.log)
	}
	now.Parent, whole.Parent = nil, nil
	for _, from := range namesOfCalls(now) {
		req := journal.ResetRequest{From: from}
		was, refused := journal.PlanReset(whole, req, m.whole.read)
		is, err := journal.PlanReset(now, req, m.read)
		if err != nil {
			continue
		}
		if refused != nil {
			m.lie("a reset is refused no more since a prune", "run %s from %s: %v", whole.Run, from, refused)
			return
		}
		for _, id := range is.Raises {
			if !slices.Contains(was.Raises, id) {
				m.lie("a refused key is held no more since a prune", "run %s from %s: %s gets a new key; with the whole history: %s",
					whole.Run, from, id, strings.Join(was.Notes, "; "))
				return
			}
		}
	}
}
