package journal

import (
	"cmp"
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
	Requested string // the point asked for
	From      string // the point used: earlier when a finished compensation would go to history
	Why       string // why From moved; "" when it did not
	Attempt   int    // the attempt the reset starts
	// Again are the calls that run again, in the order they were made. The
	// new attempt may make others the old one never reached.
	Again []PlannedCall
	// Kept are the keys of the calls that stay.
	Kept []string
	// Unsafe are the effects KeepCompensated names, by name, with the
	// compensating calls: the run goes on as if they stood.
	Unsafe map[string][]string
	// Notes are what else an operator should know: effects inside the children
	// that start again that get a new key, and a Run in one that is made again
	// although KeepCompensated names it.
	Notes []string
	// Unknown are calls of older attempts whose outcome nobody knows and that
	// no later attempt reached.
	Unknown []string
	// Raises are the identities whose decline count the reset raises.
	Raises []string

	fromSeq int64
	keep    answers                   // KeepCompensated
	used    map[int]bool              // the answers that name something undone, by their place
	marks   map[string][]Compensation // of the run's effects, where they change
	owed    []string                  // the requests whose new key those marks paid
	stands  []settledEffect           // the effects of children that KeepCompensated names
}

// settledEffect is an effect of a child that an operator said stands.
type settledEffect struct {
	run        RunID
	generation int
	key        string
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
	// CompensatedBy are the calls that undid this one, or may have; one an
	// earlier reset sent to history reads "refund#0 (attempt 1, in history)".
	CompensatedBy []string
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
// would refuse, and changes nothing. read is asked for the children that would
// start again: one of their effects may have been undone, and nobody know.
func PlanReset(v View, req ResetRequest, read ReadRun) (ResetPlan, error) {
	p := ResetPlan{Requested: req.From, From: req.From, Attempt: v.Attempt + 1}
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
	switch {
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
	var err error
	if p.keep, err = answersOf(req.KeepCompensated); err != nil {
		return p, err
	}
	next, err := v.newKeys(byKey, req)
	if err != nil {
		return p, err
	}
	if err := p.compensated(v, calls, byKey[req.From], next); err != nil {
		return p, err
	}
	for _, k := range req.NextKey {
		if key, _, _ := strings.Cut(k, "/"); k != FromBody && byKey[key].Seq < p.fromSeq {
			return p, fmt.Errorf("%w: NextKey names %s, which is before the reset point %s and does not run again: reset from it or earlier", ErrMisuse, k, p.From)
		}
	}
	raise := map[string]bool{}
	if req.From == FromBody && v.BodyDefinite {
		raise[BodyKey(v.Instance)] = true
	}
	for id, counts := range next {
		if counts {
			raise[id] = true
		}
	}
	named := map[string]bool{} // what KeepCompensated may name
	for _, id := range p.owed {
		raise[id] = true
	}
	for _, r := range calls {
		moved := after(calls, p.fromSeq)
		u, undone := undoneBy(r, moved, v.Attempt)
		by, before := r.standsSettled(moved, v.Attempt) // by an earlier reset: it may be said again
		if (undone || before) && (r.Kind != KindRun || r.Seq < p.fromSeq) {
			named[r.Key] = true
			if p.settles(p.keep, u) {
				p.unsafe(r.Key, append(u.by(v.Attempt), by...))
			}
		}
		if undone && p.keep.about(r.Key) { // given back, and standing again by another way: giving it back once more is another request
			for _, id := range u.refunds() {
				raise[id] = true
			}
		}
		if r.Seq < p.fromSeq {
			p.Kept = append(p.Kept, r.Key)
			continue
		}
		if r.Kind == KindDo && r.Declined() && r.Request != "" {
			raise[r.Request] = true
		}
		if undone && !p.keep.about(r.Key) { // made again under its old key it would come back as undone, and what undid it as done already
			for _, id := range r.compensatedBy(calls) {
				raise[id] = true
			}
			if r.Request != "" {
				raise[r.Request] = true
			}
		}
	}
	if err := p.children(v, calls, raise, next, named, req.KeepDone, read); err != nil {
		return p, err
	}
	if err := p.keepsSomething(req.KeepCompensated, named); err != nil {
		return p, err
	}
	for id := range raise {
		p.Raises = append(p.Raises, id)
	}
	slices.Sort(p.Raises)
	p.describe(v, calls, raise, req.DropSignals)
	return p, nil
}

// after are the calls a reset moves.
func after(calls []Record, seq int64) []Record {
	return slices.DeleteFunc(slices.Clone(calls), func(r Record) bool { return r.Seq < seq })
}

func (p *ResetPlan) unsafe(name string, by []string) {
	if p.Unsafe == nil {
		p.Unsafe = map[string][]string{}
	}
	p.Unsafe[name] = by
}

// newKeys are what NextKey names: true for an identity that gets a new key. A
// Run has a new one at every reset, so it may be named, by its key and with
// false, only where that says something: it may have been undone, and was.
func (v View) newKeys(byKey map[string]Record, req ResetRequest) (map[string]bool, error) {
	out := map[string]bool{}
	for _, k := range req.NextKey {
		if k == FromBody && req.From == FromBody {
			out[BodyKey(v.Instance)] = true
			continue
		}
		key, item, one := strings.Cut(k, "/")
		r, ok := byKey[key]
		if !ok || one && r.Kind != KindSpawn {
			return nil, fmt.Errorf("%w: NextKey names %q, which the run's current attempt has not made", ErrNotFound, k)
		}
		if slices.Contains(req.KeepCompensated, k) {
			return nil, fmt.Errorf("%w: %s is named by NextKey and by KeepCompensated: it was undone or it was not", ErrMisuse, k)
		}
		switch {
		case r.Kind == KindSpawn:
			links := v.links(r)
			if !one {
				for _, l := range links {
					out[l.Identity] = true
				}
				break
			}
			ids := matching(links, item)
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
			if u, ok := undoneBy(r, v.Records, v.Attempt); !ok || !u.unknown() {
				return nil, fmt.Errorf("%w: NextKey names %s, a %s: only a Do, a Call or a Spawn keeps its key across resets", ErrMisuse, k, r.Kind)
			}
			out[r.Key] = false
		}
	}
	return out, nil
}

// links are every run ever made for a Call or Spawn (design 4.7): those linked
// to it, and those a call of the same id in an earlier attempt of this
// generation started for an item or an input the current one has not. The next
// attempt may ask for any of them again.
func (v View) links(r Record) []ChildLink {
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

// compensated applies the saga rule: a reset never forgets that an effect was
// undone. When x is not itself a compensation, the point moves back to the
// earliest kept effect that was, until none is left; an effect that may have
// been undone refuses the reset, since only the provider knows whether it
// stands; and what stays carries a mark of every compensation that goes.
func (p *ResetPlan) compensated(v View, calls []Record, x Record, next map[string]bool) error {
	said := func(e Record) bool {
		_, asRun := next[e.Key]
		return p.keep.about(e.Key) || e.Request != "" && next[e.Request] || asRun
	}
	for {
		moved := after(calls, p.fromSeq)
		if err := p.keepsRun(moved, v.Attempt); err != nil {
			return err
		}
		var back *undoneEffect
		var refused []undoneEffect
		for _, e := range calls {
			u, ok := undoneBy(e, moved, v.Attempt)
			switch kept := e.Seq < p.fromSeq; {
			case !ok, kept && x.Compensates != "":
			case u.unknown() && !said(e):
				refused = append(refused, u)
			case kept && !u.unknown() && !p.keep.about(e.Key) && back == nil:
				back = &u
			}
		}
		if len(refused) > 0 {
			return p.refuse(refused, calls, x, v.Attempt)
		}
		if back == nil {
			break
		}
		e := back.effect
		p.fromSeq, p.From = e.Seq, e.Key
		p.Why = fmt.Sprintf("moved from %s to %s: %s undid %s, and this reset would forget it", p.Requested, e.Key, strings.Join(back.by(v.Attempt), ", "), e.Key)
	}
	moved := after(calls, p.fromSeq)
	mark := func(e Record, now []Compensation) {
		if slices.Equal(now, e.Compensation) {
			return
		}
		if p.marks == nil {
			p.marks = map[string][]Compensation{}
		}
		p.marks[e.Key] = now
	}
	for _, e := range calls {
		if e.Seq >= p.fromSeq {
			p.owed = append(p.owed, e.owes()...)
			if p.keep.about(e.Key) { // it goes to history as one that stands
				mark(e, e.settled(moved, v.Attempt))
			}
			continue
		}
		now := e.marks(moved, v.Attempt)
		for i, m := range now {
			if m.Outcome == UndoneUnknown && next[m.Request] { // made again under a new key: the answer to that is about another request
				now[i].Request = inAttempt(m.Request, v.Attempt)
			}
		}
		if p.keep.about(e.Key) {
			for i := range now {
				now[i].Outcome = UndoneSettled
			}
		}
		stay := calls[:len(calls)-len(moved)]
		for i, m := range now {
			if c := e.undoneIn(stay, m.Request); m.Was != "" && (c == nil || c.Attempt != m.Attempt) { // what it was about is history now
				p.owed = append(p.owed, doneAmong(now[i:i+1], func(m Compensation) Undone { return m.Was })...)
				now[i].Was = ""
			}
		}
		mark(e, now)
	}
	return nil
}

// keepsRun refuses an answer that a Run which this reset runs again stands: a
// Run has no key that lasts, so nothing could keep it.
func (p *ResetPlan) keepsRun(moved []Record, attempt int) error {
	for _, r := range moved {
		if r.Kind != KindRun || !p.keep.about(r.Key) {
			continue
		}
		if _, undone := undoneBy(r, moved, attempt); undone {
			why, later := "", onlyLater
			if p.Why != "" { // and would from a later call too
				why, later = " (the point "+p.Why+")", ""
			}
			return fmt.Errorf("%w: KeepCompensated names %s, a Run that a reset from %s runs again%s: %s%s", ErrMisuse, r.Key, p.From, why, runAgain(r.Key), later)
		}
	}
	return nil
}

// runAgain says what becomes of Run effects at or after the reset point.
func runAgain(keys string) string {
	return keys + " is a Run, which has a new key in every attempt, so this reset makes it again whatever became of it"
}

// onlyLater is the way to keep a Run at or after the reset point, where nothing
// moves the point back over it.
const onlyLater = ": only a reset from a later call keeps it"

// movesTo is where the point goes once an operator answered what nobody knows,
// and what moves it there, "" when it stays.
func (p *ResetPlan) movesTo(calls []Record, x Record, attempt int) (seq int64, why string) {
	seq = p.fromSeq
	if x.Compensates != "" {
		return seq, ""
	}
	for i := 0; i < len(calls) && calls[i].Seq < seq; i++ {
		e := calls[i]
		u, undone := undoneBy(e, after(calls, seq), attempt)
		if undone && !u.unknown() && !p.keep.about(e.Key) {
			seq, why = e.Seq, strings.Join(u.by(attempt), ", ")+" undid "+e.Key
			i = -1 // more moves with it, which may move it on
		}
	}
	return seq, why
}

// refuse says why a reset cannot decide about effects that may have been
// undone, and gives each way on as a whole request.
func (p *ResetPlan) refuse(list []undoneEffect, calls []Record, x Record, attempt int) error {
	var what, keys, keep []string
	point, moved := p.movesTo(calls, x, attempt)
	current, asRun := "", false
	var runs []string // Run effects that run again
	history := false
	from := p.Requested
	for i, u := range list {
		what = append(what, strings.Join(u.by(attempt), ", ")+" undid "+u.effect.Key)
		keys = append(keys, strconv.Quote(u.effect.Key))
		if u.effect.Kind == KindRun && u.effect.Seq >= point {
			runs = append(runs, u.effect.Key)
		} else {
			keep = append(keep, strconv.Quote(u.effect.Key))
		}
		if i == 0 && u.effect.Seq < p.fromSeq {
			from = u.effect.Key
		}
		for _, c := range u.marks {
			if c.Outcome != UndoneUnknown {
				continue
			}
			if c.Attempt != attempt {
				history = true
			} else if current == "" {
				current = c.By
				asRun = slices.ContainsFunc(calls, func(r Record) bool { return r.Key == c.By && r.Kind == KindRun })
			}
		}
	}
	msg := fmt.Sprintf("nobody knows whether %s: check the provider, and reset from %s with NextKey(%s) when it was undone", strings.Join(what, ", or "), from, strings.Join(keys, ", "))
	if len(keep) > 0 {
		msg += fmt.Sprintf(", or from %s with KeepCompensated(%s) when it was not", p.Requested, strings.Join(keep, ", "))
	}
	switch {
	case asRun: // a Run has a new key in every attempt
		msg += fmt.Sprintf("; or, only when it was not, reset from %s, which makes it again under a new key", current)
	case current != "":
		msg += fmt.Sprintf("; or reset from %s so it runs again under its own key", current)
	}
	if len(runs) > 0 {
		msg += "; " + runAgain(strings.Join(runs, ", "))
		if moved != "" {
			msg += ", since the point moves back over it: " + moved
		} else {
			msg += onlyLater
		}
	}
	if history {
		msg += "; or leave the run queued, so its path makes the compensation again"
	}
	return fmt.Errorf("%w: %s", ErrMisuse, msg)
}

// children looks into every child that would start again. An effect of one that
// a finished compensation undid gets a new key there, by the start-again's own
// write; one that may have been undone refuses the reset.
func (p *ResetPlan) children(v View, calls []Record, raise, next, named map[string]bool, keepDone bool, read ReadRun) error {
	for _, r := range calls {
		if r.Seq < p.fromSeq || r.Kind != KindCall && r.Kind != KindSpawn {
			continue
		}
		links := v.links(r)
		for _, l := range links {
			call := r.Key
			if r.Kind == KindSpawn {
				call += "/" + shortItem(links, l.Identity)
			}
			w := childWalk{p: p, read: read, call: call, named: named, keepDone: keepDone}
			if raise[l.Identity] { // a new child: nothing of this one runs again
				if read == nil {
					continue
				}
				if next[l.Identity] {
					if err := p.repeats(read, l.Run, call); err != nil {
						return err
					}
				} else if err := w.replace(v, l, call); err != nil {
					return err
				}
				continue
			}
			if err := w.enter(v, r, links, l, "", p.keep, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// repeats notes what stands or may in a child that NextKey makes a new one of,
// and in the runs below it: the new child makes it a second time, under a key of
// its own.
func (p *ResetPlan) repeats(read ReadRun, run RunID, at string) error {
	told := map[string]bool{}
	return standings(read, run, at, false, func(s standing) error {
		say := func(what string, a ...any) {
			p.Notes = append(p.Notes, fmt.Sprintf("child %s becomes a new one: %s", s.At, fmt.Sprintf(what, a...)))
		}
		what := "what its body did"
		if !s.Body() {
			what = place(s.Of, s.Generation, s.Record.Key)
		}
		switch id := string(s.Run) + "/" + cmp.Or(s.Record.Request, what); {
		case s.Gone:
			say("its run %s is gone, so what it made may be made again under a new key", s.Run)
		case s.Live:
			say("its run %s may still act, and what it does is made again under a new key", s.Run)
		case s.Pruned:
			say("its generation %d was pruned, and what it did is made again under a new key", s.Generation)
		case s.Spoken || told[id]:
		default:
			told[id] = true
			if s.Done {
				say("%s of it is done, and is made again under a new key", what)
			} else {
				say("nobody knows whether %s of it happened, and it is made again under a new key", what)
			}
		}
		return nil
	})
}

// childWalk reads one child of the run, and the children under it.
type childWalk struct {
	p        *ResetPlan
	read     ReadRun
	call     string // what NextKey names to make it a new child
	named    map[string]bool
	keepDone bool
}

// replace looks at a child that this reset, or a start again that it leads to,
// makes a new one of. One that an earlier reset replaced was looked at then.
func (w *childWalk) replace(parent View, l ChildLink, at string) error {
	c, err := w.read(l.Run)
	if err == nil && !c.startsAs(parent, l) {
		return nil
	}
	return leftBehind(w.read, l.Run, at, w.call, w.p.From) // which also says why it cannot be read
}

// startsAs reports whether the call that parent's child l was made for would
// start this very run again: the count of the call's identity says under which
// key it asks, and a child under an older one never starts again.
func (v View) startsAs(parent View, l ChildLink) bool {
	return v.Key == "" || v.Key == WithDecline(l.Identity, parent.Declines[l.Identity])
}

// enter goes into child l of a call r that parent made. at is the path of the
// parent, as people name it, and keep what the operator said of effects below it.
func (w *childWalk) enter(parent View, r Record, links []ChildLink, l ChildLink, at string, keep answers, stays bool) error {
	at += r.Key
	if r.Kind == KindSpawn {
		at += "/" + shortItem(links, l.Identity)
	}
	var inside answers
	for _, a := range keep {
		rest, err := a.into(r, links, l)
		if err != nil {
			return err
		}
		if rest != nil {
			inside = append(inside, answer{asked: a.asked, place: a.place, rest: *rest})
		}
	}
	return w.visit(parent, l, at, inside, stays)
}

// visit looks at one run: at is its path from the run being reset, keep what
// the operator said of the effects in it, and stays whether it is kept as it
// ended.
func (w *childWalk) visit(parent View, l ChildLink, at string, keep answers, stays bool) error {
	if w.read == nil {
		return fmt.Errorf("%w: a plan of a run with children needs a way to read them", ErrMisuse)
	}
	run := l.Run
	v, err := w.read(run)
	if errors.Is(err, ErrNotFound) {
		w.p.Notes = append(w.p.Notes, fmt.Sprintf("child %s (%s) was pruned: the call will fail; NextKey(%q) makes a new one", at, run, w.call))
		return nil
	}
	if err != nil {
		return err
	}
	if !v.startsAs(parent, l) {
		return nil
	}
	if keep, err = keep.in(v, at); err != nil {
		return err
	}
	stays = stays || w.keepDone && v.Status == RunDone
	raised := map[string]bool{} // these become new children
	raise := func(ids []string) {
		for _, id := range ids {
			raised[id] = !stays
		}
	}
	stands := func(r Record, key string, by []string) {
		w.p.unsafe(at+"/"+key, by)
		if r.Kind == KindRun {
			w.p.Notes = append(w.p.Notes, fmt.Sprintf("child %s: %s is a Run, which has a new key in every attempt, so this reset makes it again whatever the answer", at, key))
		}
	}
	for _, u := range v.undone() {
		key := place(v.Generation, u.generation, u.effect.Key)
		by := strings.Join(u.by(v.Attempt), ", ")
		if u.ended && !u.unknown() { // its key was raised when the generation ended, whatever is said of it now
			raise(append(u.effect.compensatedBy(v.stretch(u.generation).Records), u.effect.Request))
			if !stays {
				w.p.Notes = append(w.p.Notes, fmt.Sprintf("child %s, generation %d: %s was compensated in that generation and runs under a new key", at, u.generation, u.effect.Key))
			}
			continue
		}
		settled := w.p.settles(keep, u)
		switch {
		case settled:
			w.p.stands = append(w.p.stands, settledEffect{run, u.generation, u.effect.Key})
			raise(u.refunds())
			if !stays {
				stands(u.effect, key, u.by(v.Attempt))
			}
		case stays:
		case u.unknown():
			return fmt.Errorf("%w: child %s (%s) holds %s, and nobody knows whether %s undid it: check the provider, and reset with NextKey(%q) when it was undone, which makes a new child that does everything again under new keys, or with KeepCompensated(%q) when it was not",
				ErrMisuse, at, run, key, by, w.call, at+"/"+key)
		default:
			raise(append(u.effect.compensatedBy(v.stretch(u.generation).Records), u.effect.Request))
			w.p.Notes = append(w.p.Notes, fmt.Sprintf("child %s: %s undid %s, which runs under a new key", at, by, key))
		}
		w.named[at+"/"+key] = true
	}
	for _, g := range v.generations() {
		for _, r := range g.Records { // what an earlier reset settled holds, and may be said again
			by, ok := r.standsSettled(g.Records, g.Attempt)
			if !ok {
				continue
			}
			key := place(v.Generation, g.Generation, r.Key)
			w.p.settles(keep, undoneEffect{effect: r, generation: g.Generation})
			w.named[at+"/"+key] = true
			raise(r.owes())
			if !stays {
				stands(r, key, by)
			}
		}
	}
	for _, g := range v.generations() {
		here := slices.DeleteFunc(slices.Clone(keep), func(a answer) bool { return a.rest != "" && a.generation != g.Generation })
		for _, r := range g.Records {
			if r.Kind != KindCall && r.Kind != KindSpawn {
				continue
			}
			links := v.as(g).links(r)
			for _, l := range links {
				if raised[l.Identity] {
					if err := w.replace(v, l, at+"/"+r.Key); err != nil {
						return err
					}
					continue
				}
				if err := w.enter(v, r, links, l, at+"/"+place(v.Generation, g.Generation, ""), here, stays); err != nil {
					return err
				}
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

// stretch is one of the generations.
func (v View) stretch(generation int) Stretch {
	for _, g := range v.generations() {
		if g.Generation == generation {
			return g
		}
	}
	return Stretch{}
}

// keepsSomething refuses a KeepCompensated that names nothing that was undone
// or may have been: the operator meant another effect.
func (p *ResetPlan) keepsSomething(asked []string, named map[string]bool) error {
	for i, k := range asked {
		if !p.used[i] {
			could := "no effect was undone"
			if len(named) > 0 {
				could = "it can name " + strings.Join(slices.Sorted(maps.Keys(named)), ", ")
			}
			return fmt.Errorf("%w: KeepCompensated names %q, which no compensation undid or may have undone in what this reset runs again or keeps: %s", ErrMisuse, k, could)
		}
	}
	return nil
}

// describe fills the calls that run again and the unknown ones of the past.
func (p *ResetPlan) describe(v View, calls []Record, raise map[string]bool, drop bool) {
	untaken := map[string]string{} // signal name: the oldest kept record free after the reset
	took := map[string]bool{}
	for _, r := range calls {
		if (r.Seq < p.fromSeq || drop) && r.Took != "" { // dropped: the signals it took stay taken
			took[r.Took] = true
		}
	}
	for _, r := range v.Records {
		if r.Kind == KindSignal && !took[r.Key] && untaken[r.ID] == "" {
			untaken[r.ID] = r.Key
		}
	}
	seen := map[string]bool{}
	var before []string
	for _, r := range calls {
		seen[r.Key] = true
		if r.Seq < p.fromSeq {
			continue
		}
		c := PlannedCall{Key: r.Key, Kind: r.Kind, Action: r.Action, DependsOn: slices.Clone(before), Status: r.Status, Unknown: r.Unknown(), Ended: r.Ended}
		switch r.Kind {
		case KindDo:
			n := v.Declines[r.Request]
			if raise[r.Request] {
				n++
			}
			c.NewKey = WithDecline(r.Request, n)
			c.NoKey = !r.Keyed && !r.noEffect() && (r.Status == StatusDone || c.Unknown)
		case KindRun:
			c.NewKey = v.Instance + "/" + r.ID + "~a" + strconv.Itoa(p.Attempt)
			c.NoKey = !r.ReadOnly && (r.Status == StatusDone || c.Unknown)
		case KindCall, KindSpawn:
			for _, l := range v.Children {
				if l.Record == r.Key {
					c.Children = append(c.Children, l)
				}
			}
		case KindWait, KindSelect:
			for _, name := range strings.Split(r.Action, " | ") {
				name, _, _ = strings.Cut(name, " ")
				if k := untaken[name]; k != "" {
					c.Signal = k
					break
				}
			}
		}
		for _, m := range r.marks(calls, v.Attempt) {
			by := m.By
			if m.Attempt != v.Attempt {
				by = fmt.Sprintf("%s (attempt %d, in history)", m.By, m.Attempt)
			}
			c.CompensatedBy = append(c.CompensatedBy, by)
		}
		for _, o := range calls {
			if o.Key != r.Key && o.Kind == r.Kind && o.ID == r.ID && r.InputFP != "" && o.InputFP == r.InputFP && o.Seq >= p.fromSeq {
				c.EqualTo = append(c.EqualTo, o.Key)
			}
		}
		if r.RunsOrWaits() && r.Kind != KindSleep {
			before = append(before, r.Key)
		}
		p.Again = append(p.Again, c)
	}
	for _, s := range v.Past {
		for _, r := range s.Records {
			if s.Generation == v.Generation && r.Unknown() && !seen[r.Key] && !slices.Contains(p.Unknown, r.Key) {
				p.Unknown = append(p.Unknown, r.Key)
			}
		}
	}
}

// leftBehind refuses to make a new child of one of which something stands or
// may that no compensation speaks for (design question 37): the parent undid what
// the child returned, never what an earlier attempt of it left behind, and the
// new child would make that a second time under a key of its own. A Run does not
// count, since every attempt makes it again, nor what a later attempt reached.
func leftBehind(read ReadRun, run RunID, at, call, from string) error {
	return standings(read, run, at, true, func(s standing) error {
		where := fmt.Sprintf("child %s (%s)", s.At, s.Run)
		switch {
		case s.Gone:
			return leftError(where+" is gone, so nobody can say what it made", call, from)
		case s.Live:
			return fmt.Errorf("%w: %s may still act, and what it does then no compensation gave back: cancel it or wait until it ends, or reset from %s with NextKey(%q), which makes a new child that does everything again", ErrMisuse, where, from, call)
		case s.Spoken, s.Reached, s.Record.Kind == KindRun:
			return nil
		case s.Pruned:
			return leftError(fmt.Sprintf("%s did something in generation %d, which was pruned", where, s.Generation), call, from)
		case s.Body():
			return leftError(fmt.Sprintf("the body of %s ran in attempt %d and saved no call", where, s.Attempt), call, from)
		}
		return leftError(fmt.Sprintf("%s made %s in attempt %d", where, place(s.Of, s.Generation, s.Record.Key), s.Attempt), call, from)
	})
}

func leftError(what, call, from string) error {
	return fmt.Errorf("%w: %s, which stands or may, and nothing says it was given back: no later attempt reached it, and a new child would make it again under a new key: check the provider, and once it is given back or accepted, reset from %s with NextKey(%q), which makes a new child that does everything again", ErrMisuse, what, from, call)
}
