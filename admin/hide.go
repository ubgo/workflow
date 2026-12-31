package admin

import (
	"errors"
	"net/http"
	"reflect"
	"regexp"
	"slices"

	"github.com/ubgo/workflow"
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
		row, ok := h.shows(r, id)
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

// shown reports whether the caller may see run id ("" is no run). A run
// that is not found, names no flow or cannot be read is hidden.
func (l *runLinks) shown(id workflow.RunID) bool {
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

// way reports whether the caller may see id and every run between it and the run
// top above it: a text that says how to get from one to the other names the calls
// of them all. With no such run above id it is every run above id.
func (l *runLinks) way(id, top workflow.RunID) bool {
	for ; id != "" && id != top; id = l.parent(id) {
		if !l.shown(id) {
			return false
		}
	}
	return id == "" || l.shown(id)
}

// ways reports whether the caller may see every one of ids and the way to it from
// the run the request names: a text that names a run names the calls on that way.
func (l *runLinks) ways(ids []workflow.RunID) bool {
	return !slices.ContainsFunc(ids, func(id workflow.RunID) bool { return !l.way(id, l.self) })
}

// names reports whether msg may name a run the caller may not see, or its
// calls: by a run id, or on the way to a run it names.
func (l *runLinks) names(msg string) bool { return !l.ways(runIDsIn(msg)) }

// blank takes the ids of runs the caller may not see, or that are gone, out of a
// text.
func (l *runLinks) blank(msg string) string {
	return runIDForm.ReplaceAllStringFunc(msg, func(w string) string {
		if len(runIDsIn(w)) == 0 || l.shown(workflow.RunID(w)) {
			return w
		}
		return "a run you may not see, or that is gone"
	})
}

// children leaves out hidden children (a list of children names them by
// row, so a hidden one is dropped rather than shown blank).
func (l *runLinks) children(cs []Child) []Child {
	kept := make([]Child, 0, len(cs))
	for _, c := range cs {
		if l.shown(c.Run) {
			kept = append(kept, c)
		}
	}
	return kept
}

// detail drops hidden children and hidden holders of a limit, and replaces an advice step about a hidden
// child with one that names none; clean blanks the other links.
func (l *runLinks) detail(d *RunDetail) {
	d.Children = l.children(d.Children)
	l.limit(d.Limit)
	if d.Advice == nil {
		return
	}
	for i, s := range d.Advice.Steps {
		if !l.shown(s.Run) {
			d.Advice.Steps[i] = Step{Supported: s.Supported, Title: "Fix the child run that stopped as changed",
				Detail: "A child this run waits on stopped as changed, and you may not see it. Ask someone who may to fix the child: this run wakes by itself when the child is resumed, reset or cancelled."}
		}
	}
}

// all reports whether the caller may see every one of ids.
func (l *runLinks) all(ids []workflow.RunID) bool {
	return !slices.ContainsFunc(ids, func(id workflow.RunID) bool { return !l.shown(id) })
}

// plan drops hidden children of the calls a reset runs again, and what hidden
// runs did. The notes speak of the calls of every run the plan read, so they are
// all counted instead of shown when one of those is hidden.
func (l *runLinks) plan(p *ResetPlan) {
	for i := range p.Again {
		p.Again[i].Children = l.children(p.Again[i].Children)
	}
	open := l.all(p.read)
	p.Effects, p.EffectsHidden = l.effects(p.Effects, open)
	if !open {
		p.Notes, p.NotesHidden = nil, len(p.Notes)
	}
	notes := slices.Clone(p.Notes)
	for i := range notes { // a run that is gone could not be read
		notes[i] = l.blank(notes[i])
	}
	p.Notes = notes
}

var runIDType = reflect.TypeOf(workflow.RunID(""))

// clean returns a copy of v whose workflow.RunID fields name only runs
// the caller may see (a hidden one is blank). Texts and payloads are
// copied as they are: they are the run's own history. v itself is not
// changed (it may share slices and maps with the backend).
func (l *runLinks) clean(v any) any {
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
		if v.Type() != runIDType || l.shown(workflow.RunID(v.String())) {
			return v
		}
		return reflect.Zero(v.Type())
	}
	return v
}

// answer writes v as JSON with every run id field that names a run the
// caller may not see left blank; self are runs the request itself names.
func (h *handler[P]) answer(w http.ResponseWriter, r *http.Request, status int, v any, self ...workflow.RunID) {
	writeJSON(w, status, h.links(r, self...).clean(v))
}
