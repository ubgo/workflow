package admin

import (
	"errors"
	"maps"
	"net/http"
	"reflect"
	"regexp"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// The rule on runs a caller may not see (ActionShowRun on that run's own
// resource):
//
//   - Authorizing a run authorizes everything recorded in its own
//     history: its calls (a child's outcome, error, input and output as the
//     parent saved them), its past records, events and delivery ids. They
//     are shown as recorded, never searched for other runs.
//   - The links to another run follow that run's authorization: the
//     Children list, the holders of a full limit, an Advice step that points at a child, a child's
//     Parent, the ChangedBy link, a schedule's LastRun, list rows and every
//     other workflow.RunID field of an answer. A hidden run is left out of a
//     list, and its id field is blank.
//   - A run that is hidden and a run that does not exist get the same
//     answer: 404 with notFoundMessage.

// notFoundMessage answers a run that does not exist and a run the caller
// may not see alike.
const notFoundMessage = "no such run"

// hiddenError is an operation's error message when it names a run the
// caller may not see; the error code is still sent.
const hiddenError = "refused, for a reason that names a run you may not see"

// hiddenForward is the message of a refusal whose list holds runs the caller may
// not see.
const hiddenForward = "a run only goes forward once something of it was given back; some of what was done is in runs you may not see: ask someone who may"

// runIDForm finds candidates for a run id the library makes
// (journal.NewRunID): "r_" and 32 lowercase hex digits, wherever they
// appear in an error message (after "x_" or inside a word too). runIDsIn
// keeps those whose hex run is exactly 32 digits long, so a longer hex run
// is not taken for an id.
var runIDForm = regexp.MustCompile(`r_[0-9a-f]+`)

// runIDsIn is every run id msg names, in the form runIDForm describes.
func runIDsIn(msg string) []workflow.RunID {
	var out []workflow.RunID
	for _, w := range runIDForm.FindAllString(msg, -1) {
		if len(w) == len("r_")+32 {
			out = append(out, workflow.RunID(w))
		}
	}
	return out
}

// errNoRun is a run that does not exist, or an id the backend does not
// read.
var errNoRun = errors.New("admin: no such run")

// runResource checks a request about one run and returns the run's
// resource (id, flow and labels, so Authorize can scope a caller by flow
// or label), with set applied before Authorize sees it. A run that does
// not exist and a run the caller may not see (ActionShowRun) get the same
// 404 (notFound); a run the caller may see but not act on gets 403 for the
// action. Any other lookup error is answered here and refuses the request,
// since a bare resource could pass a rule that refuses by flow or label.
func (h *handler[P]) runResource(w http.ResponseWriter, r *http.Request, id workflow.RunID, action Action, set ...func(*Resource)) (Resource, bool) {
	row, err := h.lookup(r, id)
	res := resourceOfRow(id, row.Flow, row.Labels)
	for _, f := range set {
		f(&res)
	}
	switch {
	case errors.Is(err, errNoRun):
		h.notFound(w, r, action, res, "no such run")
		return res, false
	case err != nil:
		h.fail(w, r, err)
		return res, false
	}
	if !h.visible(r, row) {
		h.notFound(w, r, action, res, "the caller may not see the run")
		return res, false
	}
	if action == ActionShowRun {
		h.recordAllowed(r, action, res)
		return res, true
	}
	return res, h.authorize(w, r, action, res)
}

// lookup reads a run's row. A run that does not exist and an id the
// backend does not read are errNoRun; any other lookup error is returned.
// Whether the caller may see the row is visible's question.
func (h *handler[P]) lookup(r *http.Request, id workflow.RunID) (backend.RunRow, error) {
	if id == "" {
		return backend.RunRow{}, errNoRun
	}
	row, err := h.a.eng.Get(r.Context(), workflow.RunRef{ID: id})
	switch {
	case errors.Is(err, workflow.ErrNotFound), errors.Is(err, workflow.ErrMisuse):
		return backend.RunRow{}, errNoRun
	case err != nil:
		return backend.RunRow{}, err
	}
	return row, nil
}

// visible is the one check of whether the caller may see a run, built
// from the engine's row alone (id, flow, labels: never the API view,
// whose labels depend on WithLabels): ActionShowRun on the run's resource.
// A row with no flow (pruned or foreign) is never visible, so a rule that
// scopes by flow fails closed. Single reads, lists, bulk actions,
// links, a change's answer and a trigger's answer all ask it.
func (h *handler[P]) visible(r *http.Request, row backend.RunRow) bool {
	return row.Flow != "" && h.isAllowed(r, ActionShowRun, resourceOfRow(row.ID, row.Flow, row.Labels))
}

// keep is visible as a row filter for scans.
func (h *handler[P]) keep(r *http.Request) func(backend.RunRow) bool {
	return func(row backend.RunRow) bool { return h.visible(r, row) }
}

// visibleRun reports whether the caller may see run id: it exists, names a flow
// and is visible.
func (h *handler[P]) visibleRun(r *http.Request, id workflow.RunID) (backend.RunRow, bool) {
	row, err := h.lookup(r, id)
	return row, err == nil && h.visible(r, row)
}

// resourceOfRow is a run's resource from its row's flow and labels.
func resourceOfRow(id workflow.RunID, flow string, labels map[string]string) Resource {
	return Resource{Run: id, Flow: flow, Labels: maps.Clone(labels)}
}

// runLinks decides, once per run and request, whether an id-linked view
// may name a run.
type runLinks struct {
	ask   func(workflow.RunID) (parent workflow.RunID, ok bool)
	runs  map[workflow.RunID]bool
	above map[workflow.RunID]workflow.RunID // the run whose call made a run; "" for none, or an unknown one
	self  workflow.RunID                    // the run the request names, if any
}

// links is the filter for r's caller; the runs in self (the run the
// request names) are shown without asking.
func (h *handler[P]) links(r *http.Request, self ...workflow.RunID) *runLinks {
	l := &runLinks{runs: map[workflow.RunID]bool{}, above: map[workflow.RunID]workflow.RunID{}}
	l.ask = func(id workflow.RunID) (parent workflow.RunID, ok bool) {
		row, ok := h.visibleRun(r, id)
		if row.Parent != nil {
			parent = row.Parent.Run
		}
		return parent, ok
	}
	for _, id := range self {
		if id != "" {
			l.runs[id], l.self = true, id
		}
	}
	return l
}

// canSee reports whether the caller may see run id ("" is no run). A run
// that is not found, names no flow or cannot be read is hidden.
func (l *runLinks) canSee(id workflow.RunID) bool {
	if id == "" {
		return true
	}
	ok, done := l.runs[id]
	if !done {
		l.above[id], ok = l.ask(id)
		l.runs[id] = ok
	}
	return ok
}

// parent is the run whose call made id.
func (l *runLinks) parent(id workflow.RunID) workflow.RunID {
	if _, done := l.above[id]; !done {
		l.above[id], _ = l.ask(id)
	}
	return l.above[id]
}

// canSeePathTo reports whether the caller may see id and every run between it and the run
// top above it: a text that says how to get from one to the other names the calls
// of them all. With no such run above id it is every run above id.
func (l *runLinks) canSeePathTo(id, top workflow.RunID) bool {
	for ; id != "" && id != top; id = l.parent(id) {
		if !l.canSee(id) {
			return false
		}
	}
	return id == "" || l.canSee(id)
}

// canSeePathsTo reports whether the caller may see every one of ids and the way to it from
// the run the request names: a text that names a run names the calls on that way.
func (l *runLinks) canSeePathsTo(ids []workflow.RunID) bool {
	return !slices.ContainsFunc(ids, func(id workflow.RunID) bool { return !l.canSeePathTo(id, l.self) })
}

// mentionsHidden reports whether msg may name a run the caller may not see, or its
// calls: by a run id, or on the way to a run it names.
func (l *runLinks) mentionsHidden(msg string) bool { return !l.canSeePathsTo(runIDsIn(msg)) }

// redactIDs takes the ids of runs the caller may not see, or that are gone, out of a
// text.
func (l *runLinks) redactIDs(msg string) string {
	return runIDForm.ReplaceAllStringFunc(msg, func(w string) string {
		if len(runIDsIn(w)) == 0 || l.canSee(workflow.RunID(w)) {
			return w
		}
		return "a run you may not see, or that is gone"
	})
}

// canSeeAll reports whether the caller may see every one of ids.
func (l *runLinks) canSeeAll(ids []workflow.RunID) bool {
	return !slices.ContainsFunc(ids, func(id workflow.RunID) bool { return !l.canSee(id) })
}

// children leaves out hidden children (a list of children names them by
// row, so a hidden one is dropped rather than shown blank).
func (l *runLinks) children(cs []Child) []Child {
	kept := make([]Child, 0, len(cs))
	for _, c := range cs {
		if l.canSee(c.Run) {
			kept = append(kept, c)
		}
	}
	return kept
}

// limit leaves out the holders the caller may not see and counts them. The
// summary then says nothing of what they do.
func (l *runLinks) limit(w *LimitWait) {
	if w == nil {
		return
	}
	kept := make([]LimitHolder, 0, len(w.Holders))
	for _, h := range w.Holders {
		if l.canSee(h.Run) {
			kept = append(kept, h)
		}
	}
	w.Holders, w.Hidden = kept, len(w.Holders)-len(kept)
	w.Summary = w.summary()
}

// detail drops hidden children and hidden holders of a limit, and replaces an
// advice step about a hidden child with one that names none; redactLinks blanks
// the other links.
func (l *runLinks) detail(d *RunDetail) {
	d.Children = l.children(d.Children)
	l.limit(d.Limit)
	if d.Advice == nil {
		return
	}
	for i, s := range d.Advice.Steps {
		if !l.canSee(s.Run) {
			d.Advice.Steps[i] = Step{Supported: s.Supported, Title: "Fix the child run that stopped as changed",
				Detail: "A child this run waits on stopped as changed, and you may not see it. Ask someone who may to fix the child: this run wakes by itself when the child is resumed, reset or cancelled."}
		}
	}
}

// plan drops hidden children of the calls a reset runs again, and what hidden
// runs did. The notes speak of the calls of every run the plan read, so they are
// all counted instead of shown when one of those is hidden.
func (l *runLinks) plan(p *ResetPlan) {
	for i := range p.Again {
		p.Again[i].Children = l.children(p.Again[i].Children)
	}
	open := l.canSeeAll(p.read)
	p.Effects, p.EffectsHidden = l.effects(p.Effects, open)
	if !open {
		p.Notes, p.NotesHidden = nil, len(p.Notes)
	}
	notes := slices.Clone(p.Notes)
	for i := range notes { // a run that is gone could not be read
		notes[i] = l.redactIDs(notes[i])
	}
	p.Notes = notes
}

// effects drops what runs did that the caller may not see, and counts it. When
// it hides one, or open is false (a run on the way to one is hidden), the names
// say no more than what each run did itself: the way to it may name a hidden
// run's calls.
func (l *runLinks) effects(es []Effect, open bool) (kept []Effect, hidden int) {
	for _, e := range es {
		if l.canSee(e.Run) {
			kept = append(kept, e)
		} else {
			hidden++
		}
	}
	if hidden > 0 || !open {
		for i := range kept {
			kept[i].Name, kept[i].By = kept[i].own, ""
		}
	}
	return kept, hidden
}

// forward is a refusal as the caller may see it.
func (l *runLinks) forward(e *journal.ForwardError) Forward {
	// Every name starts at Top, so each run on the way from it counts.
	open := l.canSeePathTo(e.Run, e.Top) && l.canSee(e.Top)
	for _, x := range e.Effects {
		open = open && l.canSeePathTo(x.Run, e.Top)
	}
	for _, b := range e.Why { // a hidden run may have given it back, which is no effect of its own
		open = open && l.canSeePathsTo(b.Runs)
	}
	for _, w := range e.Ways {
		open = open && l.canSeePathsTo(w.Runs)
	}
	es, hidden := l.effects(effectsOf(e.Effects), open)
	if !open {
		hidden = max(hidden, 1)
	}
	f := Forward{Effects: es, Hidden: hidden}
	if f.Effects == nil {
		f.Effects = []Effect{}
	}
	if hidden > 0 {
		return f
	}
	for _, b := range e.Why {
		f.Why = append(f.Why, b.Text)
	}
	for _, w := range e.Ways {
		f.Ways = append(f.Ways, w.Text)
	}
	return f
}

var runIDType = reflect.TypeOf(workflow.RunID(""))

// redactLinks returns a copy of v whose workflow.RunID fields name only runs
// the caller may see (a hidden one is blank). Texts and payloads are
// copied as they are: they are the run's own history. v itself is not
// changed (it may share slices and maps with the backend).
func (l *runLinks) redactLinks(v any) any {
	if v == nil {
		return nil
	}
	in := reflect.ValueOf(v)
	out := reflect.New(in.Type()).Elem()
	out.Set(l.copy(in))
	return out.Interface()
}

// copy is a deep copy of v with hidden run id fields blank.
func (l *runLinks) copy(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		n := reflect.New(v.Type().Elem())
		n.Elem().Set(l.copy(v.Elem()))
		return n
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		n := reflect.New(v.Type()).Elem()
		n.Set(l.copy(v.Elem()))
		return n
	case reflect.Struct:
		n := reflect.New(v.Type()).Elem()
		n.Set(v)
		for i := range v.NumField() {
			if n.Field(i).CanSet() {
				n.Field(i).Set(l.copy(v.Field(i)))
			}
		}
		return n
	case reflect.Slice:
		if v.IsNil() || v.Type().Elem().Kind() == reflect.Uint8 {
			return v
		}
		n := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			n.Index(i).Set(l.copy(v.Index(i)))
		}
		return n
	case reflect.Array:
		n := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			n.Index(i).Set(l.copy(v.Index(i)))
		}
		return n
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		n := reflect.MakeMapWithSize(v.Type(), v.Len())
		for it := v.MapRange(); it.Next(); {
			n.SetMapIndex(l.copy(it.Key()), l.copy(it.Value()))
		}
		return n
	case reflect.String:
		if v.Type() != runIDType || l.canSee(workflow.RunID(v.String())) {
			return v
		}
		return reflect.Zero(v.Type())
	}
	return v
}

// answer writes v as JSON with every run id field that names a run the
// caller may not see left blank; self are runs the request itself names.
func (h *handler[P]) answer(w http.ResponseWriter, r *http.Request, status int, v any, self ...workflow.RunID) {
	writeJSON(w, status, h.links(r, self...).redactLinks(v))
}
