package admin

import (
	"net/http"

	"github.com/ubgo/workflow"
)

// otherRunsFilter hides, in an answer about one run or one page of runs,
// the ids of other runs (a parent, a child) the caller may not see: ActionShowRun on that run's own resource, asked silently
// and once per id. A call's Child is not filtered: it is the child's run
// key, made from this run's instance and the call's place, not a run id.
type otherRunsFilter struct {
	may  func(workflow.RunID) bool
	seen map[workflow.RunID]bool
}

// otherRuns is the filter for r's caller.
func (h *handler[P]) otherRuns(r *http.Request) *otherRunsFilter {
	return &otherRunsFilter{
		may:  func(id workflow.RunID) bool { return h.may(r, ActionShowRun, h.runResource(r, id)) },
		seen: map[workflow.RunID]bool{},
	}
}

// shown reports whether the caller may see run id ("" is no run).
func (f *otherRunsFilter) shown(id workflow.RunID) bool {
	if id == "" {
		return true
	}
	ok, done := f.seen[id]
	if !done {
		ok = f.may(id)
		f.seen[id] = ok
	}
	return ok
}

// id is id, or "" when the caller may not see that run.
func (f *otherRunsFilter) id(id workflow.RunID) workflow.RunID {
	if f.shown(id) {
		return id
	}
	return ""
}

// run clears a hidden parent.
func (f *otherRunsFilter) run(r *Run) { r.Parent = f.id(r.Parent) }

// children leaves out hidden children.
func (f *otherRunsFilter) children(cs []Child) []Child {
	kept := cs[:0]
	for _, c := range cs {
		if f.shown(c.Run) {
			kept = append(kept, c)
		}
	}
	return kept
}

// detail filters a run's detail, and names no hidden child in its advice.
func (f *otherRunsFilter) detail(d *RunDetail) {
	f.run(&d.Run)
	d.Children = f.children(d.Children)
	if d.Advice == nil {
		return
	}
	for i, s := range d.Advice.Steps {
		if !f.shown(s.Run) {
			d.Advice.Steps[i] = Step{Supported: s.Supported, Title: "Fix the child run that stopped as changed",
				Detail: "A child this run waits on stopped as changed, and you may not see it. Ask someone who may to fix the child: this run wakes by itself when the child is resumed, reset or cancelled."}
		}
	}
}

// plan leaves out hidden children of the calls a reset runs again.
func (f *otherRunsFilter) plan(p *ResetPlan) {
	for i := range p.Again {
		p.Again[i].Children = f.children(p.Again[i].Children)
	}
}
