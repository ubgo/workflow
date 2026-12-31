package journal

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// PlannedCall is one call a reset runs again.
type PlannedCall struct {
	Key    string
	Kind   Kind
	Action string
	// NewKey is the key the call sends if its input is unchanged ("" where it
	// sends none); a Call's or Spawn's is its children's to show.
	NewKey string
	// DependsOn are the calls before it that run again too: NewKey holds only
	// if its input does not change with them. Empty: the key holds.
	DependsOn []string
	Status    Status
	Unknown   bool // it may have happened
	Ended     time.Time
	// NoKey says a finished or unknown effect is sent again with nothing to
	// dedupe it: an action that does not declare Keyed, or a Run that does
	// not declare ReadOnly, and has an effect (NoEffect).
	NoKey bool
	// EqualTo are the other calls with the same id and input: a reset that
	// changes how many are made moves a key or a decline between them.
	EqualTo []string
	// Children are the children the call starts again.
	Children []ChildLink
	// Signal is the kept signal a wait would take now.
	Signal string
}

// describe fills the calls that run again and the unknown ones of the past.
func (p *ResetPlan) describe(v View, calls []Record, raise map[string]bool, drop bool, read ReadRun) error {
	if err := p.noteLeft(v, calls, read); err != nil {
		return err
	}
	free := p.freeSignals(v, calls, drop)
	var before []string
	for _, r := range calls {
		if r.Seq < p.fromSeq {
			continue
		}
		c := PlannedCall{Key: r.Key, Kind: r.Kind, Action: r.Action, DependsOn: slices.Clone(before), Status: r.Status, Unknown: r.Unknown(), Ended: r.Ended, EqualTo: p.equalTo(r, calls)}
		switch r.Kind {
		case KindDo:
			n := v.Declines[r.Request]
			if raise[r.Request] {
				n++
			}
			c.NewKey = WithDecline(r.Request, n)
			c.NoKey = r.isEffectWithoutKey()
		case KindRun:
			c.NewKey = v.Instance + "/" + r.ID + "~a" + strconv.Itoa(p.Attempt)
			c.NoKey = r.isEffectWithoutKey()
		case KindCall, KindSpawn:
			for _, l := range v.Children {
				if l.Record == r.Key {
					c.Children = append(c.Children, l)
				}
			}
		case KindWait, KindSelect:
			c.Signal = r.wouldTake(free)
		}
		if r.hasAnswer() {
			before = append(before, r.Key)
		}
		p.Again = append(p.Again, c)
	}
	p.unknownBefore(v, calls)
	return nil
}

// hasAnswer reports whether the call gives the flow something that a later call's
// input may depend on.
func (r Record) hasAnswer() bool { return r.RunsOrWaits() && r.Kind != KindSleep }

// freeSignals are the kept signals no call holds after the reset: by name, the
// key of the oldest. With drop, those the calls that run again took stay taken.
func (p *ResetPlan) freeSignals(v View, calls []Record, drop bool) map[string]string {
	took := map[string]bool{}
	for _, r := range calls {
		if (r.Seq < p.fromSeq || drop) && r.Took != "" {
			took[r.Took] = true
		}
	}
	free := map[string]string{}
	for _, r := range v.Records {
		if r.Kind == KindSignal && !took[r.Key] && free[r.ID] == "" {
			free[r.ID] = r.Key
		}
	}
	return free
}

// wouldTake is the signal among the free ones that a Wait or a Select takes at
// once: that of its first case with one, "" when it has to wait.
func (r Record) wouldTake(free map[string]string) string {
	for _, name := range strings.Split(r.Action, " | ") {
		name, _, _ = strings.Cut(name, " ")
		if k := free[name]; k != "" {
			return k
		}
	}
	return ""
}

// equalTo are the other calls that run again and ask for the same as r.
func (p *ResetPlan) equalTo(r Record, calls []Record) []string {
	var out []string
	for _, o := range calls {
		if o.Key != r.Key && o.Kind == r.Kind && o.ID == r.ID && r.InputFP != "" && o.InputFP == r.InputFP && o.Seq >= p.fromSeq {
			out = append(out, o.Key)
		}
	}
	return out
}

// unknownBefore fills the calls of the generation's older attempts whose outcome
// nobody knows and that the current attempt has not made.
func (p *ResetPlan) unknownBefore(v View, calls []Record) {
	made := map[string]bool{}
	for _, r := range calls {
		made[r.Key] = true
	}
	for _, s := range v.Past {
		for _, r := range s.Records {
			if s.Generation == v.Generation && r.Unknown() && !made[r.Key] && !slices.Contains(p.Unknown, r.Key) {
				p.Unknown = append(p.Unknown, r.Key)
			}
		}
	}
}

// noteEffectsWithoutKey notes what a child that starts again does once more with
// nothing to dedupe it, as PlannedCall.NoKey says of the run's own calls.
// It also names the calls that hold their key only with the input they had, as
// PlannedCall.DependsOn does for the run's own.
func (p *ResetPlan) noteEffectsWithoutKey(v View, at string) {
	note := func(what string, a ...any) { p.Notes = append(p.Notes, "child "+at+": "+fmt.Sprintf(what, a...)) }
	var holds []string
	for _, g := range v.generations() {
		if end := g.Trace(); end != "" && end != BodyNo && !g.BodyKeyed {
			of := ""
			if v.Generation > 1 {
				of = " of generation " + strconv.Itoa(g.Generation)
			}
			note("the body%s ran, saved no call and never read its key: what it did is done again", of)
		}
		for _, r := range g.Records {
			key := callName(v.Generation, g.Generation, r.Key)
			if !r.isEffectWithoutKey() {
				if r.hasInputKey() && (g.Generation > 1 || slices.ContainsFunc(g.Records, func(o Record) bool {
					return o.Seq < r.Seq && o.RunsOrWaits() && o.Kind != KindSleep
				})) {
					holds = append(holds, key)
				}
				continue
			}
			how := "is done"
			if r.Status != StatusDone {
				how = "may have happened"
			}
			note("%s %s, and is made again with no key a provider could match", key, how)
		}
	}
	if len(holds) > 0 {
		note("a call before %s runs again and may answer otherwise: with another input that is another request, made beside what stands", strings.Join(holds, ", "))
	}
}

// noteRepeats notes what stands or may in the children that NextKey makes a new
// one of, and in the runs below them: the new child makes it a second time,
// under a key of its own.
func (p *ResetPlan) noteRepeats(v View, read ReadRun, identity, at string) error {
	for _, m := range v.runsFor(identity) {
		p.replaced = append(p.replaced, m.run)
		if yes := v.Accepted[m.run]; yes != "" {
			if now, err := standsNow(read, m.run); err != nil {
				return err
			} else if now == yes { // said before
				continue
			}
		}
		told := map[string]bool{}
		tell := standingWalk{read, func(s Standing) error {
			say := func(what string, a ...any) {
				p.Notes = append(p.Notes, fmt.Sprintf("child %s becomes a new one: %s", s.Path, fmt.Sprintf(what, a...)))
			}
			what := "what its body did"
			if !s.Body() {
				what = callName(s.Generations, s.Generation, s.Record.Key)
			}
			switch id := string(s.Run) + "/" + cmp.Or(s.Record.Request, what); {
			case s.Gone:
				say("its run %s is gone, so what it made may be made again under a new key", s.Run)
			case s.Live:
				if !s.Stopping {
					p.stop = append(p.stop, s.Run)
				}
				say("its run %s may still act and is asked to stop. Your yes does not cover what it does until then: the call waits for it, and asks again if more stands", s.Run)
			case s.Pruned:
				say("its generation %d was pruned, and what it did is made again under a new key", s.Generation)
			case s.Word == UndoneDone || told[id]:
			default:
				told[id] = true
				if s.Done {
					say("%s of it is done, and is made again under a new key", what)
				} else {
					say("nobody knows whether %s of it happened, and it is made again under a new key", what)
				}
			}
			return nil
		}}
		if err := tell.run(m.run, at, v.claimOn(m.call, m.part), true); err != nil {
			return err
		}
	}
	return nil
}

// noteLeft says of each Call and Spawn whose input may change what its children
// leave behind then: with another input it starts others beside them.
func (p *ResetPlan) noteLeft(v View, calls []Record, read ReadRun) error {
	for _, r := range calls {
		if r.Kind != KindCall && r.Kind != KindSpawn || r.Seq < p.fromSeq || read == nil || !slices.ContainsFunc(calls, func(o Record) bool {
			return p.fromSeq <= o.Seq && o.Seq < r.Seq && o.hasAnswer()
		}) {
			continue
		}
		left, err := v.childrenLeftBehind(read, r.Key, func(ChildLink) bool { return true })
		switch {
		case err != nil:
			return err
		case len(left.kids) == 0:
		case r.Kind == KindSpawn:
			p.Notes = append(p.Notes, fmt.Sprintf("%s with another list leaves the items that are not in it as they are: %s", r.Key, left.items()))
		default:
			p.Notes = append(p.Notes, fmt.Sprintf("%s with another input leaves child %s as it is: %s", r.Key, left.kids[0].run, left.kids[0].left))
		}
	}
	return nil
}

// leftChild is a child that a call made with another input leaves as it is, and
// what of it stands or may.
type leftChild struct {
	run  RunID
	item string // of a Spawn: its short name, as NextKey takes it
	left string
}

// leftBehind are the children that a call made again leaves as they are.
type leftBehind struct {
	attempt int         // the newest that made the call; 0: none did
	kids    []leftChild // the first few of which something stands or may, or that may still act
	more    bool        // there are more of those
}

// childrenLeftBehind are the children the call had in the newest attempt that
// made it, those that goes holds for.
// Another input is another request, so nobody is asked (owner, 2026-12-26).
func (v View) childrenLeftBehind(read ReadRun, call string, goes func(ChildLink) bool) (leftBehind, error) {
	for _, s := range v.stretches() {
		if s.Instance != v.Instance || !slices.ContainsFunc(s.Children, func(l ChildLink) bool { return l.Record == call }) {
			continue
		}
		out := leftBehind{attempt: s.Attempt}
		r := s.record(call)
		for _, l := range s.Children {
			if l.Record != call || !goes(l) {
				continue
			}
			left, err := whatStands(read, l, v.claimOn(r, s))
			if err != nil {
				return leftBehind{}, err
			}
			if left == "" {
				continue
			}
			if len(out.kids) == 3 {
				out.more = true
				return out, nil
			}
			c := leftChild{run: l.Run, left: left}
			if r.Kind == KindSpawn {
				c.item = shortItem(v.atStretch(s).childrenOf(r), l.Identity)
			}
			out.kids = append(out.kids, c)
		}
		return out, nil
	}
	return leftBehind{}, nil
}

// items names the items of an older list and what stands of each.
func (b leftBehind) items() string {
	var out []string
	for _, c := range b.kids {
		out = append(out, fmt.Sprintf("%s (child %s): %s", c.item, c.run, c.left))
	}
	if b.more {
		out = append(out, "and more")
	}
	return strings.Join(out, "; ")
}

// whatStands names the first few things that stand of a child and of those below
// it. A run that may still act comes first: what it does next is told nowhere
// else.
func whatStands(read ReadRun, l ChildLink, above compensationClaim) (string, error) {
	var live, out []string
	err := standingWalk{read, func(s Standing) error {
		who := cmp.Or(s.Path, "it")
		switch {
		case s.Gone:
			out = append(out, who+" is gone, so nobody can say what it made")
			return nil
		case s.Live && s.Stopping:
			live = append(live, who+" was asked to stop, and may act until it has")
			return nil
		case s.Live:
			live = append(live, fmt.Sprintf("%s has not ended, and may still act (run %s)", who, s.Run))
			return nil
		case s.Word == UndoneDone, s.Reached:
			return nil
		}
		name := callName(s.Generations, s.Generation, s.Record.Key)
		if s.Path != "" {
			name = s.Path + "/" + name
		}
		switch {
		case s.Pruned:
			name = fmt.Sprintf("generation %d, which was pruned,", s.Generation)
		case s.Body():
			name = "the work of its body"
		}
		how := " stands"
		if !s.Done {
			how = " may stand"
		}
		out = append(out, name+how)
		return nil
	}}.run(l.Run, "", above, !l.Detached)
	out = append(live, out...)
	if n := len(out) - 3; n > 0 {
		out = append(out[:3], fmt.Sprintf("%d more", n))
	}
	return strings.Join(out, ", "), err
}
