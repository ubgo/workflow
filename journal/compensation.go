package journal

import (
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
	By      string `json:"by"`      // the compensating call's key
	Request string `json:"request"` // its request; a Run's is its key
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
// an older one, but a definite no writes none: it settles an unknown one, and
// says nothing against one that is done.
func (e Record) marks(moved []Record, attempt int) []Compensation {
	out := slices.Clone(e.Compensation)
	for _, c := range moved {
		if c.Compensates != e.Key || !e.isEffect() {
			continue
		}
		x := Compensation{By: c.Key, Request: c.Request, Attempt: attempt, Outcome: UndoneDone}
		if x.Request == "" {
			x.Request = c.Key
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
		case i >= 0:
			out[i] = x
		default:
			out = append(out, x)
		}
	}
	return out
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

// KeptInside is what a KeepCompensated list says about the child of one call:
// nil when it does not name it, EveryEffect when it names the call or the
// Spawn's item alone, else the keys inside the child. identity is the child's.
func KeptInside(keep []string, r Record, identity string) []string {
	at := r.Key
	if r.Kind == KindSpawn {
		at += "/" + itemOf(identity)
	}
	var out []string
	for _, k := range keep {
		if k == EveryEffect || k == r.Key || k == at {
			return []string{EveryEffect}
		}
		if inside, ok := strings.CutPrefix(k, at+"/"); ok {
			out = append(out, inside)
		}
	}
	return out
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
