package undo

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// effect is one effect to undo, with what its Undo needs. It is made anew by each
// plan and never saved.
type effect struct {
	ID       string // "undo-" and a hash of the effect: its undo run's name
	Path     string // "charge#0", "pay#0/charge#0", "g2/charge#0"
	Action   string
	Run      workflow.RunID // the run that made the effect
	RunKey   string
	Flow     string
	Labels   map[string]string
	Key      string
	Request  string // the identity of the call, which a reset keeps
	SentKey  string // the key that it went out under: the identity, and how often NextKey or a no moved it on
	Codec    string // of Input
	OutCodec string // of Output
	Input    []byte
	Output   []byte
}

// plan is what one undo of a target does: its effects newest first, the Runs it
// passes over, what the flow gave back itself, what Skip named, what undo cannot cover,
// and a digest of every run it read.
type plan struct {
	effects    []effect
	passed     []string
	givenBack  []GivenBack
	skipped    []Skipped
	notCovered []NotCovered
	digests    runDigests
}

// planFor lists target's effects newest first, or refuses with ErrNotCovered
// naming every effect it cannot cover. The plan beside that error holds the rest.
func planFor(ctx context.Context, store journal.InlineStore, target workflow.RunID, byName map[string]Action, skip map[string]bool) (plan, error) {
	read := readOnce(ctx, store)
	v, err := read(target)
	if err != nil {
		return plan{}, err
	}
	digests := runDigests{target: digestOf(v)}
	if err := checkNoUndo(target, v); err != nil {
		return plan{}, err
	}
	top, err := checkParents(read, v, digests)
	if err != nil {
		return plan{}, err
	}
	if v.Dry {
		return plan{}, fmt.Errorf("%w: run %s is a rehearsal: its effects never happened", workflow.ErrMisuse, target)
	}
	if !v.Status.Stopped() {
		return plan{}, fmt.Errorf("%w: run %s is %s: it may still make effects: let it end, or cancel it, and then undo it", ErrNotStopped, target, v.Status)
	}
	compensations, err := readCompensations(read, target)
	if err != nil {
		return plan{}, err
	}
	if err := compensations.checkAncestors(read, v.Run, top); err != nil {
		return plan{}, err
	}
	p := &planner{
		read:          read,
		compensations: compensations,
		store:         store,
		cancelled:     v.Status == journal.RunCancelled,
		byName:        byName,
		skip:          skip,
		names:         map[string]bool{},
		actions:       map[string]string{},
		problems:      map[string]NotCovered{},
		planned:       map[journal.RunID]bool{target: true},
		digests:       digests,
		runNames:      map[journal.RunID]runNames{},

		mayHaveRunTwice: map[string]bool{},
	}
	effects, err := p.walk(v, "")
	if err != nil {
		return plan{}, err
	}
	if err := p.openAll(ctx, effects); err != nil {
		return plan{}, err
	}
	out := plan{effects: effects, passed: p.passed, givenBack: p.givenBack, skipped: p.skipped(), digests: digests}
	if len(p.problems) > 0 {
		out.effects = slices.DeleteFunc(effects, func(e effect) bool { return p.problems[e.Path].Why != "" })
		for _, name := range slices.Sorted(maps.Keys(p.problems)) {
			out.notCovered = append(out.notCovered, p.problems[name])
		}
		if len(p.locked) > 0 { // first: with these open there may be nothing for a person to do
			return out, notOpenedError(p.locked, p.problems)
		}
		return out, notCoveredError(out.notCovered)
	}
	return out, p.checkSkips(effects)
}

// lockedEffect is an effect whose payloads the codec could not open now, by its name.
type lockedEffect struct {
	path string
	err  error
}

// openAll opens the payloads of the effects in place, so one that cannot be read (a changed
// type, a retired key) is refused before anything is undone. The codec is asked here alone: it
// cannot fail once Run has begun to give back. After an answer that the codec is away it is not
// asked for the others.
func (p *planner) openAll(ctx context.Context, effects []effect) error {
	var away error
	for i, e := range effects {
		err := away
		if err == nil {
			effects[i], err = e.opened(ctx, journal.CodecOf(p.store), p.byName[e.Action])
		}
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return hostkit.Untold(fmt.Errorf("undo: nothing was undone: ctx ended while the codec opened a payload of %s: %w", e.Path, errors.Join(context.Cause(ctx), err)))
		}
		run, readErr := readUndoRun(p.read, undoRunID(e))
		if readErr != nil {
			return readErr
		}
		why, out := e.Action+": its payloads cannot be opened ("+err.Error()+")", p.byHand()
		if isLocked(err) {
			out = p.openLater()
			p.locked = append(p.locked, lockedEffect{e.Path, err})
		}
		if journal.Temporary(err) {
			away = err
		}
		p.refuse(e.Path, e.Action, compensation{}, why, run.wayOut(out)) // one with a compensation is not planned
	}
	return nil
}

// readOnce reads each run of a plan once, so the walk that judges its effects
// and the one that lists them see the same run.
func readOnce(ctx context.Context, store journal.InlineStore) journal.ReadRun {
	seen := map[journal.RunID]journal.View{}
	return func(run journal.RunID) (journal.View, error) {
		if v, ok := seen[run]; ok {
			return v, nil
		}
		v, err := store.View(ctx, run)
		if err == nil {
			seen[run] = v
		}
		return v, err
	}
}

// planner holds what the plan of one undo knows and finds, in the target and in
// every run below it.
type planner struct {
	read          journal.ReadRun
	compensations compensations
	store         journal.InlineStore
	cancelled     bool // the target was cancelled, so it takes no resume and no reset
	byName        map[string]Action
	skip          map[string]bool
	names         map[string]bool            // the names found so far; true: Skip may name it, since it settles something
	actions       map[string]string          // the action of each call found so far, by its name
	runNames      map[journal.RunID]runNames // how the calls of each run walked so far are named
	planned       map[journal.RunID]bool     // the target and each child reached so far
	digests       runDigests
	problems      map[string]NotCovered // each effect that is not covered, by its name
	locked        []lockedEffect        // those whose payloads the codec could not open now
	passed        []string              // the Runs passed over
	givenBack     []GivenBack           // what the flow gave back itself
	// the refunds of the runs walked so far of which an earlier try may have worked too, by
	// their names
	mayHaveRunTwice map[string]bool
}

// refuse notes why the effect at path is not covered, and the way out, unless Skip names it. The
// first reason stays. action made it, "" for what no action did. covered is the compensation of it,
// the zero one when there is none: who looks at the provider has to look for that one too, or gives
// the money back twice.
func (p *planner) refuse(path, action string, covered compensation, why, out string) {
	p.names[path] = true
	if !p.skip[path] {
		if _, ok := p.problems[path]; !ok {
			sep := ", and "
			if why == action { // the compensation is the reason
				sep = ": "
			}
			if covered.by != "" {
				why += sep + covered.by + " may have given it back, or not"
			}
			p.problems[path] = NotCovered{Key: path, Action: action, Why: why + ": " + out}
		}
	}
}

// callRecord is one saved call of a run, with its attempt and generation.
type callRecord struct {
	journal.Record
	instance     string
	oldAttempt   int          // the attempt it was made in, 0 for the current one
	compensation compensation // of this call, its own or one above; zero for none
	name         string       // its place as the run page names it: "charge#0", "g2/charge#0"
	compensates  bool         // what it did gave something back: it has a link, or another try of it has
	gaveBack     bool         // it undid what it has a link to, or may have, after all later answers (journal.View.MayHaveUndone)
	stands       bool         // it did something, or may have, that no later answer settled (journal.View.Stands)
	sentKey      string       // the idempotency key it was sent under, when it is Keyed
	keyedID      string       // of an effect with an idempotency key (keyedEffectID); "" when each success counts
}

// placedEffects are effects that stand at one place in the order of a run: one of
// its own, or all of one child.
type placedEffects struct {
	seq     int64
	effects []effect
}

// runPlanner plans one run: its calls and what the plan found in it so far.
type runPlanner struct {
	*planner
	view   journal.View
	prefix string // before the name of each of its effects: "" in the target, "pay#0/" in a child
	calls  []callRecord
	placed []placedEffects
	marks  []int64      // resetMarks, once resets is there
	resets map[int]bool // takesReset for the calls after that many marks

	refused map[string][]callRecord // the linked calls that gave nothing back, by request and action, the newest first; nil: see sameAsRefund
}

// walk plans one run: its own Do effects and, at the place of the Call or
// Spawn that started them, its children's.
func (p *planner) walk(v journal.View, prefix string) ([]effect, error) {
	p.runNames[v.Run] = runNames{prefix, namerFor(v)}
	p.refuseMissingGenerations(v, prefix)
	w := &runPlanner{planner: p, view: v, prefix: prefix, calls: p.records(v)}
	w.noteNames()
	w.noteUnsureRefunds()
	for _, b := range p.bodiesOutsideCalls(v) {
		p.refuse(prefix+b.name, "", b.covered, "the body of run "+string(v.Run)+" did its work, or may have, outside any saved call", p.byHand())
	}
	for _, r := range p.passedRuns(v) {
		switch {
		case r.covered.state == journal.UndoneUnknown: // who looks has to hear of that refund
			p.refuse(prefix+r.name, "", r.covered, "the work of a workflow.Run is done, or may be", p.byHand())
		case !p.skip[prefix+r.name]:
			p.passed = append(p.passed, prefix+r.name)
		}
	}
	p.noteGivenBackByName(v, prefix)
	for _, tries := range groupByRequest(w.calls) {
		if err := w.planRequest(tries); err != nil {
			return nil, err
		}
	}
	if err := w.planChildren(); err != nil {
		return nil, err
	}
	slices.SortStableFunc(w.placed, func(a, b placedEffects) int { return cmp.Compare(b.seq, a.seq) })
	var out []effect
	for _, b := range w.placed {
		out = append(out, b.effects...)
	}
	return out, nil
}

// path names an effect or a child of the run in the whole plan.
func (w *runPlanner) path(name string) string { return w.prefix + name }

// refuseMissingGenerations refuses every ended generation whose effects cannot
// be told: one that retention pruned and whose line, all that is left of it, says
// that it did something or started a child, and one the view does not hold at
// all. Skip names such a generation "g<n>", or "g<n>/a<m>" for an older attempt.
//
// A generation that did nothing is covered, and one of which nothing was left when it was
// pruned. So is one that a done compensation of a Call above gave back for sure, unless it
// had started a child: what that child did cannot be told.
func (p *planner) refuseMissingGenerations(v journal.View, prefix string) {
	names := namerFor(v)
	kept := map[int]bool{}
	for _, s := range v.Past {
		kept[s.Generation] = true
		left := s.Pruned
		if left == nil || left.NothingLeft {
			continue
		}
		path := prefix + "g" + strconv.Itoa(s.Generation)
		if a := max(s.Attempt, 1); a < names.newestAttempt[s.Generation] {
			path += "/a" + strconv.Itoa(a)
		}
		switch c := p.compensations.of(v.Run, s.Generation, s.Attempt, ""); {
		case left.Children == 0 && !left.Stood: // it did nothing
		case left.Children == 0 && c.state == journal.UndoneDone:
			p.noteGivenBack(path, "", c)
		default:
			why := "generation " + strconv.Itoa(s.Generation) + " of run " + string(v.Run) + " was pruned, so its effects cannot be told"
			out := hadUndo(v.UndoBeganOver(s)) + p.byHandOf(v, s)
			if left.GaveBack {
				out = "something was given back in it or below it, or may have been, so ask the provider first: " + out
			}
			p.refuse(path, "", c, why, out)
		}
	}
	for g := 1; g <= names.generations; g++ {
		if g != v.Generation && !kept[g] {
			why := "generation " + strconv.Itoa(g) + " of run " + string(v.Run) + " is not kept, so its effects cannot be told"
			p.refuse(prefix+"g"+strconv.Itoa(g), "", compensation{}, why, hadUndo(v.UndoBegan())+p.byHand())
		}
	}
}

// hadUndo says of work that is not kept any more that an undo began while it may have been
// there, "" when none did.
func hadUndo(began bool) string {
	if !began {
		return ""
	}
	return "an undo of this run began before, and may have given back a part of it or all: "
}

// byHandOf is the way out of the refusal of a pruned generation. When a later attempt asked
// for the same again, a provider shows one payment for both, and undo has the later one under
// a name of its own: a person who gave it back for the pruned one would give it back twice.
func (p *planner) byHandOf(v journal.View, line journal.Stretch) string {
	var again []string
	for _, c := range v.AskedAgain(line) {
		again = append(again, p.nameOf(c))
	}
	if len(again) == 0 {
		return p.byHand()
	}
	const most = 20
	if n := len(again) - most; n > 0 {
		again = append(again[:most], fmt.Sprintf("%d more", n))
	}
	return "a later attempt asked again under the same keys, so what the provider shows may be " + strings.Join(again, ", ") +
		", or of a run below it, which undo knows by that name: " + p.onlyTheRest()
}

// records lists the run's calls in every kept attempt and generation, in the
// order the store created them.
func (p *planner) records(v journal.View) []callRecord {
	var out []callRecord
	names, compensating, gaveBack := namerFor(v), v.CompensatingCalls(), v.MayHaveUndone()
	stands := map[journal.CallPlace]bool{}
	for _, s := range v.Stands() {
		stands[journal.CallPlace{Run: v.Run, Generation: s.Generation, Attempt: s.Attempt, Key: s.Record.Key}] = true
	}
	keep := func(r journal.Record, instance, sentKey string, oldAttempt, generation, attempt int) {
		if r.Kind != journal.KindSignal && r.Kind != journal.KindEvent {
			at := journal.CallPlace{Run: v.Run, Generation: generation, Attempt: attempt, Key: r.Key}
			out = append(out, callRecord{
				Record:       r,
				instance:     instance,
				oldAttempt:   oldAttempt,
				compensates:  compensating[at],
				gaveBack:     gaveBack[at],
				stands:       stands[at],
				sentKey:      sentKey,
				name:         names.name(generation, oldAttempt, r.Key),
				compensation: p.compensations.of(v.Run, generation, attempt, r.Key),
			})
		}
	}
	for _, s := range v.Past {
		for _, r := range s.Records {
			keep(r, s.Instance, s.SentKey(r), max(s.Attempt, 1), s.Generation, s.Attempt)
		}
	}
	for _, r := range v.Records {
		if r.Input == nil {
			r.Input = v.Inputs[r.Key]
		}
		keep(r, v.Instance, v.SentKey(r), 0, v.Generation, v.Attempt)
	}
	slices.SortStableFunc(out, func(a, b callRecord) int { return cmp.Compare(a.Seq, b.Seq) })
	return out
}
