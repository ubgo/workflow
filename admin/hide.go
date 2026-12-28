package admin

import (
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"

	"github.com/ubgo/workflow"
)

// hiddenText replaces, in an answer, a text that names a run the caller
// may not see: the whole text goes, since the journal's texts about
// another run (a child's end, its error, a cancel) carry that run's own
// error and data next to its id.
const hiddenText = "(not shown: it names a run you may not see)"

// hiddenError is an operation's error message when it names a run the
// caller may not see; the error code is still sent.
const hiddenError = "refused, for a reason that names a run you may not see"

// otherRunsFilter keeps out of an answer every run the caller may not see
// (ActionShowRun on that run's own resource, asked silently and once per
// run), wherever the run shows up: a field that holds a run id, a text
// that names one (an error, a note, a delivery id, a call's output), or a
// payload. It is the one place answers go through (handler.answer and
// handler.fail), so a new field or a new library text is covered without
// a change here.
//
// A run id field (workflow.RunID) is checked as a run: a run that cannot
// be read is hidden. A text is cut into words of letters, digits, "_" and
// "-"; a word of at least minIDLen characters with a digit in it is
// looked up as a run: not found (or not an id the backend reads) means it
// is no run, any other lookup error hides the text (fail-safe). A call's
// Child is such a text: it is a run key, made from the run's instance and
// the call's place, and is shown unless it names a hidden run.
type otherRunsFilter struct {
	ask   func(workflow.RunID) (shown bool, isRun bool)
	runs  map[workflow.RunID]bool // id field: shown
	words map[string]bool         // text word: shown
}

// minIDLen is the shortest word a text check looks up as a run id.
const minIDLen = 8

// otherRuns is the filter for r's caller; the runs in self (the run the
// request names, the runs a list returns) are shown without asking.
func (h *handler[P]) otherRuns(r *http.Request, self ...workflow.RunID) *otherRunsFilter {
	f := &otherRunsFilter{runs: map[workflow.RunID]bool{}, words: map[string]bool{}}
	f.ask = func(id workflow.RunID) (bool, bool) {
		row, err := h.a.eng.Get(r.Context(), workflow.RunRef{ID: id})
		switch {
		case errors.Is(err, workflow.ErrNotFound), errors.Is(err, workflow.ErrMisuse):
			return false, false
		case err != nil:
			return false, true
		}
		return h.may(r, ActionShowRun, resourceOfRow(id, row.Flow, row.Labels)), true
	}
	for _, id := range self {
		if id != "" {
			f.runs[id], f.words[string(id)] = true, true
		}
	}
	return f
}

// shown reports whether the caller may see run id ("" is no run). A run
// that is not found, or cannot be read, is hidden.
func (f *otherRunsFilter) shown(id workflow.RunID) bool {
	if id == "" {
		return true
	}
	ok, done := f.runs[id]
	if !done {
		var isRun bool
		ok, isRun = f.ask(id)
		if !isRun {
			ok = false
		}
		f.runs[id] = ok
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

// word reports whether a word of a text may be shown: it is no run, or a
// run the caller may see.
func (f *otherRunsFilter) word(w string) bool {
	ok, done := f.words[w]
	if !done {
		shown, isRun := f.ask(workflow.RunID(w))
		ok = shown || !isRun
		f.words[w] = ok
	}
	return ok
}

// names reports whether s names a run the caller may not see.
func (f *otherRunsFilter) names(s string) bool {
	for _, w := range strings.FieldsFunc(s, notIDChar) {
		if len(w) >= minIDLen && strings.ContainsAny(w, "0123456789") && !f.word(w) {
			return true
		}
	}
	return false
}

// notIDChar splits a text into the words a run id could be.
func notIDChar(r rune) bool {
	return !(r == '_' || r == '-' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z')
}

// text is s, or hiddenText when it names a hidden run.
func (f *otherRunsFilter) text(s string) string {
	if f.names(s) {
		return hiddenText
	}
	return s
}

// children leaves out hidden children (a list of children names them by
// row, so a hidden one is dropped rather than shown blank).
func (f *otherRunsFilter) children(cs []Child) []Child {
	kept := make([]Child, 0, len(cs))
	for _, c := range cs {
		if f.shown(c.Run) {
			kept = append(kept, c)
		}
	}
	return kept
}

// detail drops hidden children and replaces an advice step about a hidden
// child with one that names none; clean does the rest.
func (f *otherRunsFilter) detail(d *RunDetail) {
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

// plan drops hidden children of the calls a reset runs again; clean does
// the rest.
func (f *otherRunsFilter) plan(p *ResetPlan) {
	for i := range p.Again {
		p.Again[i].Children = f.children(p.Again[i].Children)
	}
}

var (
	runIDType = reflect.TypeOf(workflow.RunID(""))
	rawType   = reflect.TypeOf(json.RawMessage(nil))
)

// clean returns a copy of v with every hidden run taken out: a run id
// field blank, a text naming one replaced by hiddenText, a payload naming
// one dropped, a map key naming one replaced. v itself is not changed (it
// may share slices and maps with the backend).
func (f *otherRunsFilter) clean(v any) any {
	if v == nil {
		return nil
	}
	in := reflect.ValueOf(v)
	out := reflect.New(in.Type()).Elem()
	out.Set(f.copy(in))
	return out.Interface()
}

// copy is a cleaned deep copy of v.
func (f *otherRunsFilter) copy(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		n := reflect.New(v.Type().Elem())
		n.Elem().Set(f.copy(v.Elem()))
		return n
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		n := reflect.New(v.Type()).Elem()
		n.Set(f.copy(v.Elem()))
		return n
	case reflect.Struct:
		n := reflect.New(v.Type()).Elem()
		n.Set(v)
		for i := range v.NumField() {
			if n.Field(i).CanSet() {
				n.Field(i).Set(f.copy(v.Field(i)))
			}
		}
		return n
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		if v.Type().Elem().Kind() == reflect.Uint8 {
			if f.names(string(v.Bytes())) {
				return reflect.Zero(v.Type())
			}
			return v
		}
		n := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			n.Index(i).Set(f.copy(v.Index(i)))
		}
		return n
	case reflect.Array:
		n := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			n.Index(i).Set(f.copy(v.Index(i)))
		}
		return n
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		n := reflect.MakeMapWithSize(v.Type(), v.Len())
		for it := v.MapRange(); it.Next(); {
			n.SetMapIndex(f.copy(it.Key()), f.copy(it.Value()))
		}
		return n
	case reflect.String:
		n := reflect.New(v.Type()).Elem()
		if v.Type() == runIDType {
			n.SetString(string(f.id(workflow.RunID(v.String()))))
		} else {
			n.SetString(f.text(v.String()))
		}
		return n
	}
	return v
}

// answer writes v as JSON with every run the caller may not see taken out
// (otherRunsFilter.clean); self are runs the request itself names.
func (h *handler[P]) answer(w http.ResponseWriter, r *http.Request, status int, v any, self ...workflow.RunID) {
	writeJSON(w, status, h.otherRuns(r, self...).clean(v))
}
