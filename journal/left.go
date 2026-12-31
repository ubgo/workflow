package journal

import (
	"fmt"
	"strings"
)

// mostLeft is how many things the error of a run names.
const mostLeft = 3

// left is what of the run stands or may and was not given back. A compensation is
// none of it, nor is a call of a child that says that it left nothing.
func (v View) left() []Stand {
	var out []Stand
	for _, s := range v.Stands() {
		r := s.Record
		childLeftNothing := r.Kind == KindCall && r.Err != nil && r.Err.End != nil && r.Err.End.NothingLeft
		if s.GivenBack || s.Reached || r.Compensates != "" || childLeftNothing { // Reached: the attempt that did it again speaks for it
			continue
		}
		out = append(out, s)
	}
	return out
}

// sayWhatIsLeft takes the mark "permanent" from the error of a failed run that left
// something: who reads it would take the whole run for refused, and pay another way
// for what was paid. Its text names a few of the things that are left.
func (st *RunState) sayWhatIsLeft() {
	if st.Err == nil || !hasCode(st.Err.Code, codePermanent) {
		return
	}
	v := st.view()
	left := v.left()
	if len(left) == 0 {
		return
	}
	names := make([]string, 0, mostLeft)
	for _, s := range left[:min(len(left), mostLeft)] {
		names = append(names, s.words(v.highestGeneration()))
	}
	said := strings.Join(names, ", ")
	if n := len(left) - len(names); n > 0 {
		said += fmt.Sprintf(" and %d more", n)
	}
	err := *st.Err // the caller's own stays as it is
	err.Code = AsPartial(err.Code)
	err.Msg += "; not given back: " + said
	st.Err = &err
}

// words name the thing for a person who reads that it was not given back.
func (s Stand) words(generations int) string {
	what := CallName(generations, s.Generation, s.Record.Key)
	switch {
	case s.Pruned:
		return fmt.Sprintf("what generation %d did, whose history was deleted", s.Generation)
	case s.Body():
		what = CallName(generations, s.Generation, "the work of the body")
	}
	if !s.happened() {
		what += " (nobody knows whether it was done)"
	}
	return what
}
