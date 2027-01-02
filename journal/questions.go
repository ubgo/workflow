package journal

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// This file asks what an operator must say before a child is made again.
// The write that makes a new child judges the child it replaces. The plan
// of a reset and the write that starts a child ask the same questions here, of
// the same facts; the write wins, since it comes last.

// question is one thing a reset cannot decide about its children for an
// operator.
type question struct {
	kind questionKind
	what string
	next string // what NextKey names for it
}

type questionKind int

const (
	askLeft questionKind = iota // something stands or may, and no compensation is known to have given it back
	askLive                     // a run below may still act
)

// questions are what a look into the children of a run found: what an operator
// must say first, and what is good to know.
type questions struct {
	asks    []question
	waits   []RunID  // the runs that must stop first (childStart.judge)
	live    []string // notes on the runs that may still act: they come before all others
	failing []string // notes on a call that will fail, the one found last first: they come next
	notes   []string
}

// add adds what was found after q.
func (q *questions) add(more questions) {
	q.asks, q.waits = append(q.asks, more.asks...), union(q.waits, more.waits)
	q.live = append(q.live, more.live...)
	q.failing, q.notes = slices.Concat(more.failing, q.failing), append(q.notes, more.notes...)
}

// onlyNotes is what was found of an item that nobody is asked about.
func (q questions) onlyNotes() questions {
	return questions{live: q.live, failing: q.failing, notes: q.notes}
}

// openQuestions refuses a reset until an operator answered the questions about
// its children. It matches ErrMisuse.
type openQuestions struct {
	req  ResetRequest
	asks []question
}

func (e *openQuestions) Error() string {
	return ErrMisuse.Error() + ": " + e.req.answerRequest(e.asks, "")
}

// Unwrap is ErrMisuse.
func (e *openQuestions) Unwrap() error { return ErrMisuse }

// refuseQuestions is the reset's error for the questions about its children, an
// openQuestions, or nil when there is none.
func (req ResetRequest) refuseQuestions(asks []question) error {
	if len(asks) == 0 {
		return nil
	}
	return &openQuestions{req: req, asks: asks}
}

// requestOptions are the options of a whole request, in words: next, with those
// the request gave already, since an answer is not kept from one refused reset to
// the next.
func (req ResetRequest) requestOptions(next []string) string {
	var out []string
	if next = union(req.NextKey, next); len(next) > 0 {
		out = append(out, "NextKey("+quoteNames(next)+")")
	}
	if req.KeepDone {
		out = append(out, "KeepDone")
	}
	if req.DropSignals {
		out = append(out, "DropSignals")
	}
	return strings.Join(out, " and ")
}

// answerRequest is all the questions about the reset in words, and the one
// request that answers them: followed one by one, each answer would drop the
// one before. run is the run to reset, "" for the one the reader is resetting.
func (req ResetRequest) answerRequest(asks []question, run RunID) string {
	what := map[questionKind][]string{}
	var next []string
	for _, q := range asks {
		what[q.kind] = union(what[q.kind], []string{q.what})
		next = union(next, []string{q.next})
	}
	say := func(k questionKind) string { return strings.Join(what[k], ", and ") }
	var out []string
	if len(what[askLeft]) > 0 {
		out = append(out, say(askLeft)+", which stands or may, and nothing says it was given back: "+
			"no later attempt reached it, and a new child would make it again under a new key: check the provider")
	}
	if len(what[askLive]) > 0 {
		out = append(out, say(askLive)+" may still act, and what it does then no compensation gave back: cancel it or wait until it ends")
	}
	which := ""
	if run != "" {
		which = "run " + string(run) + " "
	}
	on := fmt.Sprintf("reset %sfrom %s with %s", which, req.From, req.requestOptions(next))
	const does = ", which makes a new child that does everything again"
	switch {
	case len(what[askLeft]) > 0:
		on = ", and once it is given back or accepted, " + on + does
	default:
		on = ", or " + on + ", which asks it to stop and makes a new child that does everything again"
	}
	return strings.Join(out, "; and ") + on
}

// childRun is a run a call had: the call as it was then.
type childRun struct {
	run  RunID
	call Record
	part Stretch
}

// runsFor are the runs that the calls of this run ever started under one child
// identity, the newest first.
func (v View) runsFor(identity string) []childRun {
	var out []childRun
	for _, s := range v.stretches() {
		for _, l := range slices.Backward(s.Children) {
			if l.Identity == identity && !slices.ContainsFunc(out, func(m childRun) bool { return m.run == l.Run }) {
				out = append(out, childRun{l.Run, s.record(l.Record), s})
			}
		}
	}
	return out
}

// childCalls are the calls of a stretch that have children, and those an earlier
// attempt of its generation made and it has not, whose next attempt may. One that sent
// nothing gives way to the older one it stands for (standIn), or where nobody can say which
// that is (isUnnamed) to the one at its place.
func (v View) childCalls(s Stretch) []Record {
	var out []Record
	for _, x := range v.stretches() {
		if x.Instance != s.Instance || x.Attempt > s.Attempt {
			continue
		}
		for _, r := range x.Records {
			if r.Kind != KindCall && r.Kind != KindSpawn {
				continue
			}
			i := slices.IndexFunc(out, func(o Record) bool { return o.Key == r.Key })
			asked := func(o Record) bool { return o.Key == r.Key && !o.isUnnamed() }
			switch {
			case i >= 0:
				if out[i].isUnnamed() && r.isNamed() {
					out[i] = r
				}
			case x.Attempt == s.Attempt || !slices.ContainsFunc(s.Records, asked):
				out = append(out, r)
			}
		}
	}
	late := map[string]string{} // the place now of each older call that one which sent nothing stands for
	for i, r := range out {
		if out[i] = v.standIn(s.Instance, r); r.isUnasked() && !out[i].isUnasked() {
			late[out[i].Request] = r.Key
		}
	}
	return slices.DeleteFunc(out, func(r Record) bool { at, is := late[r.Request]; return is && at != r.Key }) // it is listed there
}

// isAskedAbout reports whether an item of a Spawn is one to ask about: one the
// newest attempt with that call had, or, while it is still starting its items,
// the one before it. An item only an older list had is told of, and asked about
// when it comes back.
func (v View) isAskedAbout(r Record, identity string) bool {
	if r.Kind != KindSpawn {
		return true
	}
	for _, s := range v.stretches() {
		if s.Instance != v.Instance || !slices.ContainsFunc(s.Children, func(l ChildLink) bool { return l.Record == r.Key }) {
			continue
		}
		if slices.ContainsFunc(s.Children, func(l ChildLink) bool { return l.Record == r.Key && l.Identity == identity }) {
			return true
		}
		if s.Attempt != r.Attempt || r.Finished() {
			return false
		}
	}
	return false
}

// childWalk reads one child of the run, and the children under it.
type childWalk struct {
	read        ReadRun
	call        string         // what NextKey names to make it a new child
	keepDone    bool           // of the reset
	dropSignals bool           // of the reset
	write       bool           // it is asked by the write that starts the child, not by a plan
	told        map[RunID]bool // of a plan: the runs its notes tell of already
}

// child looks at child l of a call r that parent made: at what a new one would
// replace, when the call would not start this very run again, else into it. at is
// the path of the parent, and raised that its identity gets a new key.
func (w childWalk) child(parent View, r Record, links []ChildLink, l ChildLink, at string, raised bool) (questions, error) {
	at += r.Key
	if r.Kind == KindSpawn {
		at += "/" + shortItem(links, l.Identity)
	}
	if !raised {
		c, err := w.read(l.Run)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return questions{}, err
		}
		if err != nil || c.isStartOf(parent, l) {
			return w.visit(l.Run, at)
		}
	}
	return w.replace(parent, l.Identity, at)
}

// isStartOf reports whether the call that parent's child l was made for would
// start this very run again: the count of the call's identity says under which
// key it asks, and a child under an older one never starts again.
func (v View) isStartOf(parent View, l ChildLink) bool {
	return v.Key == "" || v.Key == WithDecline(l.Identity, parent.Declines[l.Identity])
}

// visit looks at one run: at is its path from the run being reset.
func (w childWalk) visit(run RunID, at string) (questions, error) {
	if w.told != nil {
		w.told[run] = true
	}
	v, err := w.read(run)
	if errors.Is(err, ErrNotFound) {
		return questions{notes: []string{fmt.Sprintf("child %s (%s) was pruned: the call will fail; NextKey(%q) makes a new one", at, run, w.call)}}, nil
	}
	if err != nil || w.keepDone && v.Status == RunDone { // kept: nothing of it runs again
		return questions{}, err
	}
	lost := slices.IndexFunc(v.Past, func(s Stretch) bool { return s.Continued && s.Pruned != nil && s.Pruned.Took })
	if lost >= 0 && !w.dropSignals {
		note := fmt.Sprintf("child %s: generation %d (%s) was pruned: the signals it took cannot be offered again; the call will fail, or reset with DropSignals",
			at, v.Past[lost].Generation, run)
		return questions{failing: []string{note}}, nil // so nothing of it runs again
	}
	found := questions{notes: v.notesOnNoKey(at)}
	if v.Status.isLive() { // it may act after the plan, and after the reset
		found.live = append(found.live, fmt.Sprintf("child %s: its run %s may still act and is asked to stop. What it does with no key until it has "+
			"is made again, and nobody is asked: cancel it, or wait until it ends, and plan again", at, run))
	}
	most := v.highestGeneration()
	for _, g := range v.generations() {
		in := v.atStretch(g)
		for _, r := range v.childCalls(g) {
			links := in.childrenOf(r)
			for _, l := range links {
				more, err := w.child(in, r, links, l, at+"/"+CallName(most, g.Generation, ""), false)
				if err != nil {
					return found, err
				}
				if !in.isAskedAbout(r, l.Identity) || !v.isOfThisStart(g) { // asked about when the run comes to it again
					more = more.onlyNotes()
				}
				if !in.isAskedAbout(r, l.Identity) { // the newest list lacks it, so it is left behind too
					delete(w.told, l.Run)
				}
				found.add(more)
			}
		}
		if w.told != nil {
			left, err := w.notesOnReplaced(in, "child "+at+": ", func(string) bool { return false })
			if found.notes = append(found.notes, left...); err != nil {
				return found, err
			}
		}
	}
	return found, nil
}

// replace asks about every run a call had under an identity, for a new child in
// their place. A yes given for one holds while nothing of it changed.
func (w childWalk) replace(parent View, identity, at string) (questions, error) {
	var found questions
	for _, m := range parent.runsFor(identity) {
		above := parent.claimOnRun(ChildLink{Run: m.run, Identity: identity})
		if m.call.Compensates != "" || parent.linkedChildren()[childAsked{m.run, identity}] { // what its last attempt did belongs to the effect it undid
			above = compensationClaim{made: true, inherited: true}
		}
		more, err := w.askAbout(m.run, at, above)
		if err != nil {
			return found, err
		}
		if len(more.asks) > 0 {
			said, err := parent.isAccepted(w.read, m.run)
			if err != nil {
				return found, err
			}
			if said {
				more.asks = nil
			}
		}
		found.add(more)
	}
	return found, nil
}

// isAccepted reports whether an operator said to make again what stands of a run,
// and nothing of it changed since.
func (v View) isAccepted(read ReadRun, run RunID) (bool, error) {
	yes := v.Accepted[run]
	if yes == "" {
		return false, nil
	}
	now, err := standsNow(read, run)
	return err == nil && now == yes, err
}

// askAbout asks about a child, at the path at, that would become a new one
// while something it did stands or may and no compensation is known to have given it
// back: the new child would make that a second time under a key of its own. A Run does
// not count, since every attempt makes it again, nor what a later attempt settled
// (Stand.Reached). A run that was asked to stop is waited for: a plan asks the child to
// stop before the call is made again.
func (w childWalk) askAbout(run RunID, at string, above compensationClaim) (questions, error) {
	var found questions
	err := standingWalk{w.read, func(s Standing) error {
		where := fmt.Sprintf("child %s (%s)", s.Path, s.Run)
		q := question{kind: askLeft, next: w.call}
		switch {
		case s.Gone:
			q.what = where + " is gone, so nobody can say what it made"
		case s.Live && s.Stopping:
			found.waits = append(found.waits, s.Run)
			return nil
		case s.Live:
			q.kind, q.what = askLive, where
		case s.Word == UndoneDone, s.Reached, s.Record.Kind == KindRun:
			return nil
		case s.Pruned:
			q.what = fmt.Sprintf("%s did something in generation %d, which was pruned", where, s.Generation)
		case s.Body():
			q.what = fmt.Sprintf("the body of %s ran in attempt %d and saved no call", where, s.Attempt)
		default:
			q.what = fmt.Sprintf("%s made %s in attempt %d", where, CallName(s.Generations, s.Generation, s.Record.Key), s.Attempt)
		}
		if !s.Gone && !s.Live {
			q.what += s.doubt().question() + s.in.perhapsTwice(s.Record)
		}
		found.asks = append(found.asks, q)
		return nil
	}}.run(run, at, above, !w.write)
	return found, err
}

// standingFacts is what counts of a Standing when somebody said yes to it: what was done, and
// what became of it.
type standingFacts struct {
	Run                                       RunID
	Live, Gone, Done, GivenBack, Reached, Cut bool
	Word                                      Undone
	Generation, Attempt                       int
	Key, Request                              string
}

func (s Standing) facts() standingFacts {
	return standingFacts{s.Run, s.Live, s.Gone, s.Done, s.GivenBack, s.Reached, s.Pruned, s.Word, s.Generation, s.Attempt, s.Record.Key, s.Record.Request}
}

// standsNow is a digest of all that stands of a run and of those below it, ""
// while one of them may still act: nobody can say yes to what it does next.
func standsNow(read ReadRun, run RunID) (string, error) {
	h, live := sha256.New(), false
	enc := json.NewEncoder(h)
	err := Standings(read, run, func(s Standing) error {
		live = live || s.Live
		return enc.Encode(s.facts())
	})
	if err != nil || live {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)[:16]), nil
}

// saveAcceptance saves an operator's yes to making again what stands of the runs
// that NextKey replaces.
func (st *RunState) saveAcceptance(read ReadRun, runs []RunID) error {
	for _, id := range runs {
		yes, err := standsNow(read, id)
		if err != nil {
			return err
		}
		if yes == "" {
			delete(st.Accepted, id)
			continue
		}
		if st.Accepted == nil {
			st.Accepted = map[RunID]string{}
		}
		st.Accepted[id] = yes
	}
	return nil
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
