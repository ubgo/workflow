package journal

import (
	"fmt"
	"maps"
	"slices"
	"strings"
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
	calls := v.calls()
	byKey := map[string]Record{}
	job := true
	for _, r := range calls {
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
	undoes := v.Parent.isUndoing()
	for _, k := range req.NextKey {
		if r := byKey[strings.Split(k, "/")[0]]; undoes && (r.isStandingEffect() || k == FromBody && v.BodyEnd != "" && v.BodyEnd != BodyNo) {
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
