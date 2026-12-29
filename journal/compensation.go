package journal

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Undone is what is known of one compensation that a reset sent to history.
type Undone string

const (
	UndoneDone    Undone = "done"    // it undid the effect
	UndoneUnknown Undone = "unknown" // it may or may not have
	UndoneSettled Undone = "settled" // an operator said the effect stands (KeepCompensated)
)

// Compensation is the mark a reset leaves on an effect it keeps while it
// moves a compensation of that effect to history: one per compensating
// request, so one that is done never hides another nobody knows about. It is
// never part of the match, and it moves with its record.
type Compensation struct {
	By string `json:"by"` // the compensating call's key
	// Request is what was asked, by the key it was sent under: an entry is
	// replaced by the answer to the same one only. A Run has a new key in every
	// attempt, so its request is its record's key and that attempt.
	Request string `json:"request"`
	Attempt int    `json:"attempt"` // the attempt whose history holds it
	Outcome Undone `json:"outcome"`
	// Was is what an operator settled, done or unknown, while the compensation
	// is still where it was: the entry holds for as long as that one, of this
	// Attempt, says the same. Done also owes Request a new key, since the effect
	// was given back and stands again: the write that sends the effect or the
	// compensation to history pays it.
	Was Undone `json:"was,omitempty"`
	// Started is when the compensation was first made: it speaks for no run that
	// ended later (stands.go).
	Started time.Time `json:"started,omitzero"`
}

// isEffect reports whether a call may be compensated.
func (r Record) isEffect() bool { return r.Kind == KindDo || r.Kind == KindRun || r.Kind == KindCall }

// marks are the entries of effect e once the compensating records among moved
// have gone to the history of attempt. A newer outcome of a request replaces
// an older one, but nothing takes back one that is done, and a definite no
// writes none: it only settles an unknown one.
func (e Record) marks(moved []Record, attempt int) []Compensation {
	out := slices.Clone(e.Compensation)
	for _, c := range moved {
		if c.Compensates != e.Key || !e.isEffect() {
			continue
		}
		x := Compensation{By: c.Key, Request: c.asks(), Attempt: attempt, Outcome: UndoneDone, Started: c.Started}
		if c.Unknown() {
			x.Outcome = UndoneUnknown
		}
		i := slices.IndexFunc(out, func(o Compensation) bool { return o.Request == x.Request })
		switch {
		case c.Status != StatusDone && !c.Unknown():
			if i >= 0 && out[i].Outcome == UndoneUnknown {
				out = slices.Delete(out, i, i+1)
			}
		case i >= 0 && out[i].Was == x.Outcome && out[i].Attempt == c.Attempt: // an operator settled this very answer
		case i >= 0 && out[i].Outcome == UndoneDone && x.Outcome == UndoneUnknown: // it did it once, whatever became of asking again
		case i >= 0:
			out[i] = x
		default:
			out = append(out, x)
		}
	}
	return out
}

// asks is what a compensation asked for: its request, or for a Run, which has
// none, its key in its attempt.
func (r Record) asks() string {
	if r.Request == "" {
		return inAttempt(r.Key, r.Attempt)
	}
	return r.Request
}

// settled are the entries of effect e, a record among recs, once an operator
// said that it stands, whatever its compensations among recs and its marks did.
func (e Record) settled(recs []Record, attempt int) []Compensation {
	out := e.marks(recs, attempt)
	for i, m := range out {
		if m.Outcome == UndoneSettled {
			continue
		}
		out[i].Outcome, out[i].Was = UndoneSettled, m.Outcome
		if c := e.undoneIn(recs, m.Request); c != nil {
			out[i].Attempt = c.Attempt
		}
	}
	return out
}

// undoneIn is the record among recs that made a compensating request of e.
func (e Record) undoneIn(recs []Record, request string) *Record {
	i := slices.IndexFunc(recs, func(c Record) bool { return c.Compensates == e.Key && c.asks() == request })
	if i < 0 {
		return nil
	}
	return &recs[i]
}

// owes are the requests that settled entries of e owe a new key.
func (e Record) owes() []string {
	return doneAmong(e.Compensation, func(m Compensation) Undone { return m.Was })
}

// doneAmong are the requests, one that needs no new key left out, of the
// entries that say done.
func doneAmong(marks []Compensation, says func(Compensation) Undone) []string {
	var out []string
	for _, m := range marks {
		if says(m) == UndoneDone && !ofOneAttempt(m.Request) {
			out = append(out, m.Request)
		}
	}
	return out
}

// standsSettled reports whether effect e, a record among recs, stands because an
// operator said so, and which compensations that is about.
func (e Record) standsSettled(recs []Record, attempt int) (by []string, ok bool) {
	if _, undone := undoneBy(e, recs, attempt); undone {
		return nil, false
	}
	for _, m := range e.Compensation {
		if m.Outcome == UndoneSettled {
			by = append(by, m.By)
		}
	}
	return by, len(by) > 0
}

// inAttempt is a request whose key no other attempt sends.
func inAttempt(request string, attempt int) string {
	return request + "~a" + strconv.Itoa(attempt)
}

// compensatedBy are the identities of the requests that undid effect e, or were
// to: those of the records among moved, and those its marks name. When e gets a
// new key they get one too, in the same write, since under the old one a refund
// that names the order gives back the charge before. One that no count is kept
// for has a new key by itself: a Run's, in every attempt.
func (e Record) compensatedBy(moved []Record) []string {
	var out []string
	for _, c := range moved {
		if c.Compensates == e.Key && c.Request != "" {
			out = append(out, c.Request)
		}
	}
	for _, m := range e.Compensation {
		if !ofOneAttempt(m.Request) {
			out = append(out, m.Request)
		}
	}
	return out
}

// ofOneAttempt reports whether inAttempt made a request.
func ofOneAttempt(request string) bool {
	i := strings.LastIndexByte(request, '~')
	return i >= 0 && strings.HasPrefix(request[i:], "~a")
}

// undoneEffect is an effect whose compensation state is done or unknown.
type undoneEffect struct {
	effect     Record
	generation int            // 0 in the run a reset is asked for, which only ever resets its current one
	ended      bool           // its generation is an ended one
	marks      []Compensation // those that are done or unknown
}

// refunds are the requests that undid the effect and are done: when it stands
// again all the same, its next compensation is another request. One that nobody
// knows about keeps its key, whatever the others did.
func (u undoneEffect) refunds() []string {
	return doneAmong(u.marks, func(m Compensation) Undone { return m.Outcome })
}

// unknown reports the state: one compensation nobody knows about is enough,
// whatever the others did.
func (u undoneEffect) unknown() bool {
	return slices.ContainsFunc(u.marks, func(c Compensation) bool { return c.Outcome == UndoneUnknown })
}

// by names the compensations that give the effect its state: those in the
// history by their attempt, unless it is now, the current one.
func (u undoneEffect) by(now int) []string {
	var out []string
	for _, c := range u.marks {
		if !u.unknown() || c.Outcome == UndoneUnknown {
			s := c.By
			if c.Attempt != now {
				s += " of attempt " + strconv.Itoa(c.Attempt)
			}
			out = append(out, s)
		}
	}
	return out
}

// undoneAmong are the effects of recs that recs, or the marks on them, undid
// or may have undone.
func undoneAmong(recs []Record, attempt int) []undoneEffect {
	var out []undoneEffect
	for _, e := range recs {
		if u, ok := undoneBy(e, recs, attempt); ok {
			out = append(out, u)
		}
	}
	return out
}

func undoneBy(e Record, moved []Record, attempt int) (undoneEffect, bool) {
	u := undoneEffect{effect: e, marks: slices.DeleteFunc(e.marks(moved, attempt), func(c Compensation) bool { return c.Outcome == UndoneSettled })}
	return u, len(u.marks) > 0
}

// undone are a run's undone effects, those of its ended generations included:
// what matters when it starts again from its first.
func (v View) undone() []undoneEffect {
	out := undoneAmong(v.Records, v.Attempt)
	for i := range out {
		out[i].generation = v.Generation
	}
	for _, s := range v.Past {
		if s.Continued {
			for _, u := range undoneAmong(s.Records, s.Attempt) {
				u.generation, u.ended = s.Generation, true
				out = append(out, u)
			}
		}
	}
	return out
}

// place is a record's name among those of a child: in one that continued as new
// each generation numbers its calls from 0, so the name says which, counted
// from 1 ("g1/charge#0").
func place(generations, generation int, key string) string {
	if generations <= 1 {
		return key
	}
	return "g" + strconv.Itoa(generation) + "/" + key
}

// Uncompensated returns the first current record that a compensation in the
// history undid, or may have, while no current record compensates it: the run
// would end as if the effect stood.
func Uncompensated(recs []Record) (Record, Compensation, bool) {
	for _, e := range recs {
		u, ok := undoneBy(e, nil, 0)
		if ok && !slices.ContainsFunc(recs, func(c Record) bool { return c.Compensates == e.Key }) {
			return e, u.marks[0], true
		}
	}
	return Record{}, Compensation{}, false
}

// answer is one name of a KeepCompensated, as it reads from the run a plan is
// looking at: an effect or a path to one.
type answer struct {
	asked      string
	place      int // in the request's list
	generation int // of the run it reads from, as in an undoneEffect
	rest       string
}

type answers []answer

func answersOf(keep []string) (answers, error) {
	if keep != nil && len(keep) == 0 {
		return nil, fmt.Errorf("%w: KeepCompensated names no effect", ErrMisuse)
	}
	var out answers
	for i, k := range keep {
		if k == "" || strings.HasSuffix(k, "/") {
			return nil, fmt.Errorf("%w: KeepCompensated names %q: want a call, or a path to an effect in its child", ErrMisuse, k)
		}
		out = append(out, answer{asked: k, place: i, rest: k})
	}
	return out, nil
}

// about reports whether an answer names this effect of the run being reset.
func (a answers) about(key string) bool {
	return slices.ContainsFunc(a, func(x answer) bool { return x.rest == key })
}

// settles reports whether the answers keep an effect that was undone, or may
// have been. It marks those that do as having named something.
func (p *ResetPlan) settles(keep answers, u undoneEffect) (settled bool) {
	for _, x := range keep {
		if x.rest == u.effect.Key && x.generation == u.generation {
			if p.used == nil {
				p.used = map[int]bool{}
			}
			p.used[x.place] = true
			settled = true
		}
	}
	return settled
}

// in are the answers as they read inside a child, at the path at: each says
// which generation it means. "g1/charge#0" says so itself; a name without one
// is refused when calls of several generations have it, since it would answer
// for a month nobody was asked about.
func (a answers) in(v View, at string) (answers, error) {
	out := slices.Clone(a)
	for i, x := range out {
		key, more, _ := strings.Cut(x.rest, "/")
		if n, err := strconv.Atoi(strings.TrimPrefix(key, "g")); err == nil && place(2, n, "") == key+"/" {
			out[i].generation, out[i].rest = n, more
			if more == "" { // a generation is not an effect: it names nothing
				out[i].rest = key
			}
			continue
		}
		out[i].generation = v.Generation
		var fits []int
		for _, g := range v.generations() {
			if v.has(g, key, more) {
				fits = append(fits, g.Generation)
			}
		}
		slices.Sort(fits)
		if len(fits) > 1 {
			var long []string
			for _, n := range fits {
				long = append(long, at+"/"+place(v.Generation, n, x.rest))
			}
			return nil, fmt.Errorf("%w: KeepCompensated names %q, which fits a call in %d generations of the child: name the one you mean, %s", ErrMisuse, x.asked, len(fits), strings.Join(long, " or "))
		}
		if len(fits) == 1 {
			out[i].generation = fits[0]
		}
	}
	return out, nil
}

// has reports whether a generation holds the call a name begins with: for a
// Spawn, the one with that item.
func (v View) has(g Stretch, key, more string) bool {
	return slices.ContainsFunc(g.Records, func(r Record) bool {
		if r.Key != key || !r.isEffect() && r.Kind != KindSpawn {
			return false
		}
		item, _, _ := strings.Cut(more, "/")
		if r.Kind != KindSpawn || item == "" {
			return true
		}
		return len(matching(v.as(g).links(r), item)) > 0
	})
}

// into is what is left of an answer inside child l of call r; nil when it is
// about something else. The name of the call alone answers for that call, never
// for an effect inside its child, which is a question of its own.
func (a answer) into(r Record, links []ChildLink, l ChildLink) (*string, error) {
	rest, ok := strings.CutPrefix(a.rest, r.Key+"/")
	if !ok {
		return nil, nil
	}
	if r.Kind == KindSpawn {
		item, more, _ := strings.Cut(rest, "/")
		switch ids := matching(links, item); {
		case len(ids) > 1:
			return nil, fmt.Errorf("%w: KeepCompensated names %q, which fits %d items of %s: give more of its hash", ErrMisuse, a.asked, len(ids), r.Key)
		case len(ids) == 0 || ids[0] != l.Identity:
			return nil, nil
		}
		rest = more // "" names the item, which is no effect: nothing in the child has that name
	}
	return &rest, nil
}

// itemOf is a Spawn item's name, "<hash>#<k>", from its child's identity.
func itemOf(identity string) string { return identity[strings.LastIndexByte(identity, '/')+1:] }

// shortItem is an item as people read it: its hash cut to the shortest form,
// at least four digits, that no other item of the Spawn has.
func shortItem(links []ChildLink, identity string) string {
	hash, k, _ := strings.Cut(itemOf(identity), "#")
	for n := min(4, len(hash)); n < len(hash); n++ {
		if s := hash[:n] + "#" + k; len(matching(links, s)) == 1 {
			return s
		}
	}
	return hash + "#" + k
}

// matching are the identities of the items a name, shortened or not, fits.
func matching(links []ChildLink, item string) []string {
	hash, k, ok := strings.Cut(item, "#")
	var out []string
	for _, l := range links {
		h, n, _ := strings.Cut(itemOf(l.Identity), "#")
		if ok && hash != "" && strings.HasPrefix(h, hash) && n == k && !slices.Contains(out, l.Identity) {
			out = append(out, l.Identity)
		}
	}
	return out
}
