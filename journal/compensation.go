package journal

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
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
}

// EveryEffect in a list of effects to keep stands for all of them. It is how a
// KeepCompensated that names a call alone reaches that call's child.
const EveryEffect = "*"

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
		x := Compensation{By: c.Key, Request: c.Request, Attempt: attempt, Outcome: UndoneDone}
		if x.Request == "" {
			x.Request = inAttempt(c.Key, c.Attempt)
		}
		if c.Unknown() {
			x.Outcome = UndoneUnknown
		}
		i := slices.IndexFunc(out, func(o Compensation) bool { return o.Request == x.Request })
		switch {
		case c.Status != StatusDone && c.Definite:
			if i >= 0 && out[i].Outcome == UndoneUnknown {
				out = slices.Delete(out, i, i+1)
			}
		case i >= 0 && out[i].Outcome == UndoneDone && x.Outcome == UndoneUnknown: // it did it once, whatever became of asking again
		case i >= 0:
			out[i] = x
		default:
			out = append(out, x)
		}
	}
	return out
}

// inAttempt is a request whose key no other attempt sends.
func inAttempt(request string, attempt int) string {
	return request + "~a" + strconv.Itoa(attempt)
}

// undoneEffect is an effect whose compensation state is done or unknown.
type undoneEffect struct {
	effect     Record
	generation int            // the ended generation it is in; 0: the current one
	marks      []Compensation // those that are done or unknown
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
	for _, s := range v.Past {
		if s.Continued {
			for _, u := range undoneAmong(s.Records, s.Attempt) {
				u.generation = s.Generation
				out = append(out, u)
			}
		}
	}
	return out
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

// names reports whether a list of effects to keep has this one.
func names(keep []string, key string) bool {
	return slices.Contains(keep, EveryEffect) || slices.Contains(keep, key)
}

// KeptInside is what a reset passed down about one child, named by its
// identity: nil when nothing, EveryEffect when all of it was named, else the
// effects and children inside it.
func KeptInside(keep []string, identity string) []string {
	var out []string
	for _, k := range keep {
		if k == EveryEffect || k == identity {
			return []string{EveryEffect}
		}
		if inside, ok := strings.CutPrefix(k, identity+"/"); ok {
			out = append(out, inside)
		}
	}
	return out
}

// answer is one name of a KeepCompensated, as it reads from the run a plan is
// looking at: "" for everything in it, else an effect or a path to one.
type answer struct {
	asked string
	place int // in the request's list
	rest  string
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
		out = append(out, answer{k, i, k})
	}
	return out, nil
}

// about reports whether an answer covers an effect of this run.
func (a answers) about(key string) bool {
	return slices.ContainsFunc(a, func(x answer) bool { return x.rest == "" || x.rest == key })
}

// all reports whether an answer covers the whole run.
func (a answers) all() bool {
	return slices.ContainsFunc(a, func(x answer) bool { return x.rest == "" })
}

// settles is about for an effect that was undone, or may have been: it marks
// the answers as having named something.
func (p *ResetPlan) settles(keep answers, key string) bool {
	for _, x := range keep {
		if x.rest == "" || x.rest == key {
			if p.used == nil {
				p.used = map[int]bool{}
			}
			p.used[x.place] = true
		}
	}
	return keep.about(key)
}

// into is what is left of an answer inside child l of call r; nil when it is
// about something else.
func (a answer) into(r Record, links []ChildLink, l ChildLink) (*string, error) {
	rest := ""
	if a.rest == "" || a.rest == r.Key {
		return &rest, nil
	}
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
		rest = more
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
