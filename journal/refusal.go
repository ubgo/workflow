package journal

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// question is one thing a reset cannot decide about its children for an
// operator.
type question struct {
	kind questionKind
	what string
	next string // what NextKey names for it
	keep string // what KeepCompensated names for it instead (askUndone)
}

type questionKind int

const (
	askLeft   questionKind = iota // something stands or may, and nothing speaks for it
	askLive                       // a run below may still act
	askUndone                     // nobody knows whether an effect was undone
)

// naming is a whole request's names: next and keep, with those the request gave
// already, since an answer is not kept from one refused reset to the next. A new
// child has nothing of the old one to keep.
func (p *ResetPlan) naming(next, keep []string) string {
	var was []string
	for i, k := range p.req.KeepCompensated {
		if len(p.asks) == 0 || p.used[i] { // every child was looked at, and a name that answers nothing is refused
			was = append(was, k)
		}
	}
	was = slices.DeleteFunc(was, func(k string) bool {
		return slices.ContainsFunc(next, func(n string) bool { return k == n || strings.HasPrefix(k, n+"/") })
	})
	next = union(slices.DeleteFunc(slices.Clone(p.req.NextKey), func(n string) bool { return slices.Contains(keep, n) }), next)
	keep = union(was, keep)
	var out []string
	if len(next) > 0 {
		out = append(out, "NextKey("+quoted(next)+")")
	}
	if len(keep) > 0 {
		out = append(out, "KeepCompensated("+quoted(keep)+")")
	}
	if p.req.KeepDone {
		out = append(out, "KeepDoneChildren()")
	}
	if p.req.DropSignals {
		out = append(out, "DropTakenSignals()")
	}
	return strings.Join(out, " and ")
}

// refusal is the reset's error for the questions about its children, nil when
// there is none.
func (p *ResetPlan) refusal() error {
	if len(p.asks) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrMisuse, p.wayOn(""))
}

// wayOn asks all the questions at once and answers them in one request: followed
// one by one, each answer would drop the one before. run is the run to reset, ""
// for the one the reader is resetting.
func (p *ResetPlan) wayOn(run RunID) string {
	what := map[questionKind][]string{}
	var next, keep, sure []string // sure: the calls that only NextKey answers
	for _, q := range p.asks {
		what[q.kind] = union(what[q.kind], []string{q.what})
		next = union(next, []string{q.next})
		if q.keep == "" {
			sure = union(sure, []string{q.next})
		} else {
			keep = union(keep, []string{q.keep})
		}
	}
	keep = slices.DeleteFunc(keep, func(k string) bool { // a call that becomes a new child keeps nothing
		return slices.ContainsFunc(sure, func(n string) bool { return k == n || strings.HasPrefix(k, n+"/") })
	})
	say := func(k questionKind) string { return strings.Join(what[k], ", and ") }
	var out []string
	if len(what[askUndone]) > 0 {
		out = append(out, say(askUndone)+": check the provider")
	}
	if len(what[askLeft]) > 0 {
		out = append(out, say(askLeft)+", which stands or may, and nothing says it was given back: no later attempt reached it, and a new child would make it again under a new key: check the provider")
	}
	if len(what[askLive]) > 0 {
		out = append(out, say(askLive)+" may still act, and what it does then no compensation gave back: cancel it or wait until it ends")
	}
	which := ""
	if run != "" {
		which = "run " + string(run) + " "
	}
	on := fmt.Sprintf("reset %sfrom %s with %s", which, p.From, p.naming(next, nil))
	const does = ", which makes a new child that does everything again"
	switch {
	case len(what[askLeft]) > 0:
		on = ", and once it is given back or accepted, " + on + does
	case len(what[askUndone]) > 0:
		on = ", and " + on + " when it was undone" + does + " under new keys"
	default:
		on = ", or " + on + ", which asks it to stop and makes a new child that does everything again"
	}
	if len(keep) > 0 {
		on += ", or with " + p.naming(sure, keep) + " when it was not"
	}
	return strings.Join(out, "; and ") + on
}

// union is a, then what of b it lacks.
func union[T comparable](a, b []T) []T {
	out := slices.Clone(a)
	for _, x := range b {
		if !slices.Contains(out, x) {
			out = append(out, x)
		}
	}
	return out
}

// quoted are names as an operator writes them.
func quoted(names []string) string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = strconv.Quote(n)
	}
	return strings.Join(out, ", ")
}
