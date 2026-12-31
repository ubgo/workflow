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
}

type questionKind int

const (
	askLeft questionKind = iota // something stands or may, and no compensation covers it
	askLive                     // a run below may still act
)

// requestOptions are the options of a whole request, in words: next, with those
// the request gave already, since an answer is not kept from one refused reset to
// the next.
func (p *ResetPlan) requestOptions(next []string) string {
	var out []string
	if next = union(p.req.NextKey, next); len(next) > 0 {
		out = append(out, "NextKey("+quoteNames(next)+")")
	}
	if p.req.KeepDone {
		out = append(out, "KeepDone")
	}
	if p.req.DropSignals {
		out = append(out, "DropSignals")
	}
	return strings.Join(out, " and ")
}

// refuseOpenQuestions is the reset's error for the questions about its children,
// nil when there is none.
func (p *ResetPlan) refuseOpenQuestions() error {
	if len(p.questions) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrMisuse, p.answerRequest(""))
}

// answerRequest is all the questions in words, and the one request that answers
// them: followed one by one, each answer would drop the one before. run is the
// run to reset, "" for the one the reader is resetting.
func (p *ResetPlan) answerRequest(run RunID) string {
	what := map[questionKind][]string{}
	var next []string
	for _, q := range p.questions {
		what[q.kind] = union(what[q.kind], []string{q.what})
		next = union(next, []string{q.next})
	}
	say := func(k questionKind) string { return strings.Join(what[k], ", and ") }
	var out []string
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
	on := fmt.Sprintf("reset %sfrom %s with %s", which, p.From, p.requestOptions(next))
	const does = ", which makes a new child that does everything again"
	switch {
	case len(what[askLeft]) > 0:
		on = ", and once it is given back or accepted, " + on + does
	default:
		on = ", or " + on + ", which asks it to stop and makes a new child that does everything again"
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

// quoteNames writes names as an operator writes them.
func quoteNames(names []string) string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = strconv.Quote(n)
	}
	return strings.Join(out, ", ")
}
