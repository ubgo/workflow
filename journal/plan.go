package journal

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ResetPlan is what a reset of one run would do, read from its history and
// changing nothing: the preview an operator sees, and what a store acts on.
type ResetPlan struct {
	From    string // the point asked for
	Attempt int    // the attempt the reset starts
	// Again are the calls that run again, in the order they were made. The
	// new attempt may make others the old one never reached.
	Again []PlannedCall
	// Kept are the keys of the calls that stay.
	Kept []string
	// Effects are all that was done, was given back, still stands or still runs,
	// over the run and every run below it, when the run gave something back.
	Effects []Effect
	// Notes are what else an operator should know: the effects inside the
	// children that start again that are sent again with nothing to dedupe
	// them, and those that get a new key.
	Notes []string
	// Unknown are calls of older attempts whose outcome nobody knows and that
	// no later attempt reached.
	Unknown []string
	// Raises are the identities whose decline count the reset raises.
	Raises []string
	// Read are the other runs the plan was worked out from, below this one and
	// above it. Notes and the names of Effects may speak of any of them: a host
	// that hides runs shows neither to somebody who may not see one of these.
	// It is for showing, never for deciding.
	Read []RunID

	fromSeq   int64
	req       ResetRequest
	questions []question // what an operator must say of the children first
	waits     []RunID    // the runs that must stop first (childStart.judge)
	replaced  []RunID    // the runs that NextKey replaces
	stop      []RunID    // those below them that no cancel of this reset would reach
}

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

// ReadRun reads another run of the store: a child, ErrNotFound when there is
// none.
type ReadRun func(RunID) (View, error)

// PlanReset works out a reset of the run v shows. It refuses what the reset
// would refuse, a *ForwardError when a compensation is in its way, and changes
// nothing. read is asked for the runs below that would start again, and for those
// above; only a run that never had either can be planned without one.
func PlanReset(v View, req ResetRequest, read ReadRun) (ResetPlan, error) {
	if read == nil && v.hasFamily() {
		return ResetPlan{}, fmt.Errorf("%w: the plan of a reset of run %s needs a way to read its children and the run above it", ErrMisuse, v.Run)
	}
	seen := map[RunID]bool{}
	if from := read; from != nil {
		read = func(id RunID) (View, error) {
			c, err := from(id)
			if err == nil && id != v.Run {
				seen[id] = true
			}
			return c, err
		}
	}
	p, err := planReset(v, req, read)
	p.Read = slices.Sorted(maps.Keys(seen))
	return p, err
}

// hasFamily reports whether a run called v, or v ever called one, in whichever
// attempt or generation.
func (v View) hasFamily() bool {
	return v.Parent != nil || slices.ContainsFunc(v.stretches(), func(s Stretch) bool { return len(s.Children) > 0 })
}

func planReset(v View, req ResetRequest, read ReadRun) (ResetPlan, error) {
	p := ResetPlan{From: req.From, Attempt: v.Attempt + 1, req: req}
	var calls []Record
	byKey := map[string]Record{}
	job := true
	for _, r := range v.Records {
		if r.Kind == KindSignal {
			continue
		}
		calls = append(calls, r)
		byKey[r.Key] = r
		job = job && !r.RunsOrWaits()
	}
	reset := false // the attempt saved no call, and an earlier one did
	if job {
		for _, s := range v.Past {
			reset = reset || slices.ContainsFunc(s.Records, Record.RunsOrWaits)
		}
	}
	switch {
	case reset && (req.From == FromStart || req.From == FromBody):
	case job != (req.From == FromBody):
		if job {
			return p, fmt.Errorf("%w: run %s is a plain job: reset it from %q", ErrMisuse, v.Run, FromBody)
		}
		return p, fmt.Errorf("%w: run %s saved calls: reset it from one of them or from %q", ErrMisuse, v.Run, FromStart)
	case req.From == FromBody, req.From == FromStart:
	default:
		r, ok := byKey[req.From]
		if !ok {
			return p, fmt.Errorf("%w: run %s has no call %q in its current attempt", ErrNotFound, v.Run, req.From)
		}
		p.fromSeq = r.Seq
	}
	children := v.childCalls(v.stretches()[0])
	every := maps.Clone(byKey) // a call only an earlier attempt made can be named too
	for _, r := range children {
		if _, ok := byKey[r.Key]; !ok {
			every[r.Key] = r
		}
	}
	next, err := v.newKeys(every, req)
	if err != nil {
		return p, err
	}
	if err := p.checkForwardOnly(v, calls, byKey[req.From], next, read); err != nil {
		return p, err
	}
	for _, k := range req.NextKey {
		if key, _, _ := strings.Cut(k, "/"); byKey[key].Key != "" && byKey[key].Seq < p.fromSeq {
			return p, fmt.Errorf("%w: NextKey names %s, which is before the reset point %s and does not run again: reset from it or earlier", ErrMisuse, k, p.From)
		}
	}
	raise := map[string]bool{}
	if job && v.BodyEnd == BodyNo { // as a start again by a parent judges it
		raise[BodyKey(v.Instance)] = true
	}
	maps.Copy(raise, next)
	for _, r := range calls {
		if r.Seq < p.fromSeq {
			p.Kept = append(p.Kept, r.Key)
			continue
		}
		if r.Kind == KindDo && r.Declined() && r.Request != "" {
			raise[r.Request] = true
		}
	}
	if err := p.lookIntoChildren(v, children, raise, next, read); err != nil {
		return p, err
	}
	if err := p.refuseOpenQuestions(); err != nil {
		return p, err
	}
	for id := range raise {
		p.Raises = append(p.Raises, id)
	}
	slices.Sort(p.Raises)
	return p, p.describe(v, calls, raise, req.DropSignals, read)
}

// newKeys are the identities that NextKey gives a new key. A Run has a new one at
// every reset, and a compensation that is done or may be never gets one: it would
// be a second refund.
func (v View) newKeys(byKey map[string]Record, req ResetRequest) (map[string]bool, error) {
	out, back := map[string]bool{}, v.ofGeneration(v.Instance)
	undoes := v.Parent != nil && v.Parent.Undoing
	for _, k := range req.NextKey {
		if r := byKey[strings.Split(k, "/")[0]]; undoes && (r.acted() || k == FromBody && v.BodyEnd != "" && v.BodyEnd != BodyNo) {
			return nil, fmt.Errorf("%w: NextKey names %s, which is done or may be, in a run that gives something back: a new key would give it back a second time", ErrMisuse, k)
		}
		if k == FromBody && req.From == FromBody {
			out[BodyKey(v.Instance)] = true
			continue
		}
		key, item, one := strings.Cut(k, "/")
		r, ok := byKey[key]
		if !ok || one && r.Kind != KindSpawn {
			return nil, fmt.Errorf("%w: NextKey names %q, which the run's current attempt has not made", ErrNotFound, k)
		}
		if i := slices.IndexFunc(back, func(u compensation) bool { return u.Key == r.Key }); i >= 0 {
			return nil, fmt.Errorf("%w: NextKey names %s, which %s %s: a new key would give it back a second time", ErrMisuse, k, back[i].verb(), back[i].Compensates)
		}
		switch {
		case r.Kind == KindSpawn:
			links := v.childrenOf(r)
			if !one {
				for _, l := range links {
					out[l.Identity] = true
				}
				break
			}
			ids := matchItems(links, item)
			switch {
			case len(ids) == 0:
				return nil, fmt.Errorf("%w: NextKey names %q, and %s has no child for that item", ErrNotFound, k, key)
			case len(ids) > 1:
				return nil, fmt.Errorf("%w: NextKey names %q, which fits %d items of %s: give more of its hash", ErrMisuse, k, len(ids), key)
			}
			out[ids[0]] = true
		case (r.Kind == KindDo || r.Kind == KindCall) && r.Request == "":
			return nil, fmt.Errorf("%w: NextKey names %s, which sent nothing: its key is not used yet", ErrMisuse, k)
		case r.Kind == KindDo, r.Kind == KindCall:
			out[r.Request] = true
		default:
			return nil, fmt.Errorf("%w: NextKey names %s, a %s: only a Do, a Call or a Spawn keeps its key across resets", ErrMisuse, k, r.Kind)
		}
	}
	return out, nil
}

// childrenOf are all runs ever made for a Call or Spawn (design 4.7): those
// linked to it, and those a call of the same id in an earlier attempt of this
// generation started for an item or an input the current one has not. The next
// attempt may ask for any of them again.
func (v View) childrenOf(r Record) []ChildLink {
	var out []ChildLink
	linked := map[string]bool{}
	for _, c := range v.Children {
		linked[c.Identity] = true
		if c.Record == r.Key {
			out = append(out, c)
		}
	}
	for _, s := range slices.Backward(v.Past) { // the newest child of a request is the one that counts
		for _, c := range s.Children {
			id, _, _ := strings.Cut(c.Record, "#")
			mine := r.Kind == KindSpawn && id == r.ID || r.Request != "" && c.Identity == r.Request
			if s.Instance == v.Instance && mine && !linked[c.Identity] {
				linked[c.Identity] = true
				out = append(out, c)
			}
		}
	}
	return out
}

// lookIntoChildren looks into every child that would start again: at what a new
// one would replace, and at what is sent again.
func (p *ResetPlan) lookIntoChildren(v View, calls []Record, raise, next map[string]bool, read ReadRun) error {
	current := map[string]bool{}
	for _, r := range v.Records {
		current[r.Key] = true
	}
	for _, r := range calls {
		if current[r.Key] && r.Seq < p.fromSeq {
			continue
		}
		links := v.childrenOf(r)
		if len(links) > 0 && read == nil {
			return fmt.Errorf("%w: a plan of a run with children needs a way to read them", ErrMisuse)
		}
		for _, l := range links {
			call := r.Key
			if r.Kind == KindSpawn {
				call += "/" + shortItem(links, l.Identity)
			}
			if next[l.Identity] {
				if err := p.noteRepeats(v, read, l.Identity, call); err != nil {
					return err
				}
				continue
			}
			w := childWalk{p: p, read: read, call: call, keepDone: p.req.KeepDone}
			before := len(p.questions)
			if err := w.child(v, r, links, l, "", raise[l.Identity]); err != nil {
				return err
			}
			if !v.isAskedAbout(r, l.Identity) {
				p.questions = p.questions[:before]
			}
		}
	}
	return nil
}

// childWalk reads one child of the run, and the children under it.
type childWalk struct {
	p        *ResetPlan
	read     ReadRun
	call     string // what NextKey names to make it a new child
	keepDone bool
	write    bool // it is asked by the write that starts the child, not by a plan
}

// child looks at child l of a call r that parent made: at what a new one would
// replace, when the call would not start this very run again, else into it. at is
// the path of the parent, and raised that its identity gets a new key.
func (w *childWalk) child(parent View, r Record, links []ChildLink, l ChildLink, at string, raised bool) error {
	at += r.Key
	if r.Kind == KindSpawn {
		at += "/" + shortItem(links, l.Identity)
	}
	if !raised {
		c, err := w.read(l.Run)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if err != nil || c.isStartOf(parent, l) {
			return w.visit(parent, l, at)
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
func (w *childWalk) visit(parent View, l ChildLink, at string) error {
	v, err := w.read(l.Run)
	if errors.Is(err, ErrNotFound) {
		w.p.Notes = append(w.p.Notes, fmt.Sprintf("child %s (%s) was pruned: the call will fail; NextKey(%q) makes a new one", at, l.Run, w.call))
		return nil
	}
	if err != nil || w.keepDone && v.Status == RunDone { // kept: nothing of it runs again
		return err
	}
	if i := slices.IndexFunc(v.Past, func(s Stretch) bool { return s.Continued && s.Pruned != nil && s.Pruned.Took }); i >= 0 && !w.p.req.DropSignals {
		w.p.Notes = slices.Insert(w.p.Notes, 0, fmt.Sprintf("child %s: generation %d (%s) was pruned: the signals it took cannot be offered again; the call will fail, or reset with DropSignals", at, v.Past[i].Generation, l.Run))
		return nil // so nothing of it runs again
	}
	w.p.noteEffectsWithoutKey(v, at)
	for _, g := range v.generations() {
		in := v.atStretch(g)
		for _, r := range v.childCalls(g) {
			links := in.childrenOf(r)
			for _, l := range links {
				before, waits := len(w.p.questions), len(w.p.waits)
				if err := w.child(in, r, links, l, at+"/"+callName(v.Generation, g.Generation, ""), false); err != nil {
					return err
				}
				if !in.isAskedAbout(r, l.Identity) {
					w.p.questions, w.p.waits = w.p.questions[:before], w.p.waits[:waits]
				}
			}
		}
	}
	return nil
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

// generations are the current stretch, and then every ended generation the run
// goes through again when it starts from its first.
func (v View) generations() []Stretch {
	out := v.stretches()[:1]
	for _, s := range v.Past {
		if s.Continued {
			out = append(out, s)
		}
	}
	return out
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

// noteLeft says of each Call and Spawn whose input may change what its children
// leave behind then: with another input it starts others beside them.
func (p *ResetPlan) noteLeft(v View, calls []Record, read ReadRun) error {
	for _, r := range calls {
		if r.Kind != KindCall && r.Kind != KindSpawn || r.Seq < p.fromSeq || read == nil || !slices.ContainsFunc(calls, func(o Record) bool {
			return p.fromSeq <= o.Seq && o.Seq < r.Seq && o.hasAnswer()
		}) {
			continue
		}
		_, kids, more, err := v.childrenLeftBehind(read, r.Key, func(ChildLink) bool { return true })
		switch {
		case err != nil:
			return err
		case len(kids) == 0:
		case r.Kind == KindSpawn:
			p.Notes = append(p.Notes, fmt.Sprintf("%s with another list leaves the items that are not in it as they are: %s", r.Key, itemsLeft(kids, more)))
		default:
			p.Notes = append(p.Notes, fmt.Sprintf("%s with another input leaves child %s as it is: %s", r.Key, kids[0].run, kids[0].left))
		}
	}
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
