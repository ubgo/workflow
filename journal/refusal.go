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
	was := slices.DeleteFunc(slices.Clone(p.req.KeepCompensated), func(k string) bool {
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
	return strings.Join(out, " and ")
}

// refusal is the reset's error for the questions about its children, nil when
// there is none. It asks them all at once and answers them in one request:
// followed one by one, each answer would drop the one before.
func (p *ResetPlan) refusal() error {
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
	if len(p.asks) == 0 {
		return nil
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
	on := fmt.Sprintf("reset from %s with %s", p.From, p.naming(next, nil))
	const does = ", which makes a new child that does everything again"
	switch {
	case len(what[askLeft]) > 0:
		on = ", and once it is given back or accepted, " + on + does
	case len(what[askUndone]) > 0:
		on = ", and " + on + " when it was undone" + does + " under new keys"
	default:
		on = ", or " + on + does
	}
	if len(keep) > 0 {
		on += ", or with " + p.naming(sure, keep) + " when it was not"
	}
	return fmt.Errorf("%w: %s%s", ErrMisuse, strings.Join(out, "; and "), on)
}

// union is a, then what of b it lacks.
func union(a, b []string) []string {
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

// leftBehind asks about a child that would become a new one while something it
// did stands or may and no compensation speaks for it (design question 37): the
// parent undid what the child returned, never what an earlier attempt of it left
// behind, and the new child would make that a second time under a key of its own.
// A Run does not count, since every attempt makes it again, nor what a later
// attempt reached. call is what NextKey names.
func leftBehind(read ReadRun, run RunID, at, call string) (asks []question, err error) {
	err = standings(read, run, at, true, func(s standing) error {
		where := fmt.Sprintf("child %s (%s)", s.At, s.Run)
		q := question{kind: askLeft, next: call}
		switch {
		case s.Gone:
			q.what = where + " is gone, so nobody can say what it made"
		case s.Live:
			q.kind, q.what = askLive, where
		case s.Spoken, s.Reached, s.Record.Kind == KindRun:
			return nil
		case s.Pruned:
			q.what = fmt.Sprintf("%s did something in generation %d, which was pruned", where, s.Generation)
		case s.Body():
			q.what = fmt.Sprintf("the body of %s ran in attempt %d and saved no call", where, s.Attempt)
		default:
			q.what = fmt.Sprintf("%s made %s in attempt %d", where, place(s.Of, s.Generation, s.Record.Key), s.Attempt)
		}
		asks = append(asks, q)
		return nil
	})
	return asks, err
}
