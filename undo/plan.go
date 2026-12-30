package undo

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"

	workflow "github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// step is one effect the undo run undoes: saved by the plan call, so an undo
// that resumes undoes the same list.
type step struct {
	ID       string            `json:"id"`   // "undo-" and a hash of the effect: its undo run's name
	Path     string            `json:"path"` // "charge#0", "pay#0/charge#0", "g2/charge#0"
	Action   string            `json:"action"`
	Run      workflow.RunID    `json:"run"` // the run that made the effect
	RunKey   string            `json:"runKey,omitempty"`
	Flow     string            `json:"flow"`
	Labels   map[string]string `json:"labels,omitempty"`
	Key      string            `json:"key"`
	Codec    string            `json:"codec,omitempty"`
	OutCodec string            `json:"outCodec,omitempty"`
	Input    []byte            `json:"in,omitempty"`
	Output   []byte            `json:"out,omitempty"`
}

// plan is what one undo of a target does: its steps newest first, the Runs it
// passes over, and a digest of every run it read.
type plan struct {
	steps  []step
	passed []string
	at     stamps
}

// planFor lists target's effects newest first, or refuses with ErrNotCovered
// naming every effect it cannot cover.
func planFor(ctx context.Context, store journal.InlineStore, target workflow.RunID, byName map[string]Action, skip map[string]bool) (plan, error) {
	read := cached(ctx, store)
	v, err := read(target)
	if err != nil {
		return plan{}, err
	}
	at := stamps{target: stampOf(v)}
	top, err := parentAllows(read, v, at)
	if err != nil {
		return plan{}, err
	}
	if v.Dry {
		return plan{}, fmt.Errorf("%w: run %s is a rehearsal: its effects never happened", workflow.ErrMisuse, target)
	}
	if !v.Status.Stopped() {
		return plan{}, fmt.Errorf("%w: run %s is %s: it may still make effects; cancel it, then undo it", workflow.ErrMisuse, target, v.Status)
	}
	w, err := wordsOf(read, target)
	if err != nil {
		return plan{}, err
	}
	if err := w.spokenAbove(read, v.Run, top); err != nil {
		return plan{}, err
	}
	p := &planner{read: read, words: w, store: store, byName: byName, skip: skip, problems: map[string]string{}, seen: map[journal.RunID]bool{target: true}, at: at}
	steps, err := p.walk(v, "")
	if err != nil {
		return plan{}, err
	}
	// Every payload is opened now, so one a codec can no longer read (a
	// retired key, a changed type) is refused before anything is undone.
	for _, s := range steps {
		if err := byName[s.Action].check(ctx, decoder{store, s}, s.Input, s.Output); err != nil {
			p.refuse(s.Path, s.Action+": its payloads cannot be opened: "+err.Error())
		}
	}
	if len(p.problems) > 0 {
		return plan{}, notCovered(p.problems)
	}
	return plan{steps: steps, passed: p.passed, at: at}, nil
}

// cached reads each run of a plan once, so the walk that judges its effects
// and the one that lists them see the same run.
func cached(ctx context.Context, store journal.InlineStore) journal.ReadRun {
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

// parentAllows refuses a child run while a run above it has not stopped, since
// it may still compensate the Call that leads down to it, and one that a
// compensating call started. It returns the topmost run. Every ancestor is
// stamped with the plan, so one that moves stops the undo too.
func parentAllows(read journal.ReadRun, v journal.View, at stamps) (journal.RunID, error) {
	cur := v
	for cur.Parent != nil {
		pv, err := read(cur.Parent.Run)
		if errors.Is(err, journal.ErrNotFound) {
			return "", &NotCoveredError{msg: fmt.Sprintf("run %s is under run %s, which is no longer kept: its compensations cannot be told", v.Run, cur.Parent.Run)}
		}
		if err != nil {
			return "", err
		}
		if err := linkAllows(v.Run, cur.Run, pv); err != nil {
			return "", err
		}
		at[pv.Run] = stampOf(pv)
		cur = pv
	}
	return cur.Run, nil
}

// linkAllows checks the link from pv down to its child run child, on the
// way to target.
func linkAllows(target, child journal.RunID, pv journal.View) error {
	if !pv.Status.Stopped() {
		return fmt.Errorf("%w: run %s is under run %s, which is %s and may still compensate it; undo once it stopped", workflow.ErrMisuse, target, pv.Run, pv.Status)
	}
	linked, pruned := false, false
	check := func(links []journal.ChildLink, recs []journal.Record) error {
		for _, l := range links {
			if l.Run != child {
				continue
			}
			linked = true
			for _, r := range recs {
				if r.Key == l.Record && r.Compensates != "" {
					return fmt.Errorf("%w: run %s is under a compensation run %s made at %s: it is never undone", workflow.ErrMisuse, target, pv.Run, r.Key)
				}
			}
		}
		return nil
	}
	for _, s := range pv.Past {
		pruned = pruned || s.Pruned != nil && s.Pruned.Children > 0
		if err := check(s.Children, s.Records); err != nil {
			return err
		}
	}
	if err := check(pv.Children, pv.Records); err != nil {
		return err
	}
	if !linked && pruned {
		return &NotCoveredError{msg: fmt.Sprintf("run %s is under run %s, whose generation that started it was pruned: its compensations cannot be told", target, pv.Run)}
	}
	return nil
}

// stamps holds, for the target and every child the plan read, a digest of
// what the run held then: its status, generation and attempt, and every
// record's key, status, order and tries. A resume that ends where it began
// still adds or changes records, so it changes the digest.
type stamps map[journal.RunID]string

func stampOf(v journal.View) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s|%d|%d|%d|%d|%s|%s|%d|%d\n", v.Status, v.Generation, v.Attempt, len(v.Past), len(v.Children), v.BodyKey, v.BodyEnd, v.BodyTries, v.LastPass.UnixNano())
	put := func(rs []journal.Record) {
		fmt.Fprintf(h, "%d\n", len(rs))
		for _, r := range rs {
			fmt.Fprintf(h, "%q|%s|%d|%d|%d|%t\n", r.Key, r.Status, r.Seq, r.Tries, r.Snoozes, r.Definite)
		}
	}
	put(v.Records)
	for _, s := range v.Past {
		put(s.Records)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// still refuses when a run the plan read moved since (a reset or resume of
// the target or of a child): the plan may no longer match its effects.
func still(ctx context.Context, store journal.InlineStore, at stamps) error {
	for _, run := range slices.Sorted(maps.Keys(at)) {
		v, err := store.View(ctx, run)
		if err != nil {
			return err
		}
		if stampOf(v) != at[run] {
			return fmt.Errorf("%w: run %s changed while it was undone (now %s, generation %d, attempt %d); call Run again", workflow.ErrMisuse, run, v.Status, v.Generation, v.Attempt)
		}
	}
	return nil
}

type planner struct {
	read     journal.ReadRun
	words    words
	store    journal.InlineStore
	byName   map[string]Action
	skip     map[string]bool
	seen     map[journal.RunID]bool
	at       stamps
	problems map[string]string // why each effect is not covered, by its name
	passed   []string          // the Runs passed over
}

func (p *planner) refuse(path, why string) {
	if !p.skip[path] {
		if _, ok := p.problems[path]; !ok {
			p.problems[path] = why
		}
	}
}

// rec is one record of a run with the stretch it sits in.
type rec struct {
	journal.Record
	instance string
	moved    bool           // in an old attempt's or ended generation's history
	stretch  int            // the attempt of the stretch it sits in; 0 when current
	word     journal.Undone // what became of the compensation that speaks for it
	name     string         // its place as the run page names it: "charge#0", "g2/charge#0"
	effect   string         // a keyed effect's request and key index; "" for one success
}

// block is a run of steps that sits at one place in the run's order.
type block struct {
	seq   int64
	steps []step
}

// runWalk plans one run: its calls and what the plan found in it so far.
type runWalk struct {
	*planner
	v      journal.View
	prefix string // before the name of each of its effects: "" in the target, "pay#0/" in a child
	recs   []rec
	blocks []block
}

// walk plans one run: its own Do effects and, at the place of the Call or
// Spawn that started them, its children's.
func (p *planner) walk(v journal.View, prefix string) ([]step, error) {
	p.gaps(v, prefix)
	w := &runWalk{planner: p, v: v, prefix: prefix, recs: p.records(v)}
	for _, name := range p.bodies(v) {
		p.refuse(prefix+name, "the body of run "+string(v.Run)+" did its work, or may have, outside any saved call")
	}
	for _, name := range p.passedRuns(v) {
		if !p.skip[prefix+name] {
			p.passed = append(p.passed, prefix+name)
		}
	}
	for _, tries := range requests(w.recs) {
		w.doEffects(tries)
	}
	if err := w.children(); err != nil {
		return nil, err
	}
	slices.SortStableFunc(w.blocks, func(a, b block) int { return cmp.Compare(b.seq, a.seq) })
	var out []step
	for _, b := range w.blocks {
		out = append(out, b.steps...)
	}
	return out, nil
}

// path names an effect or a child of the run in the whole plan.
func (w *runWalk) path(name string) string { return w.prefix + name }

// generations is the highest generation the view knows: the current one, or
// a later one a reset from an earlier generation moved to history.
func generations(v journal.View) int {
	n := v.Generation
	for _, s := range v.Past {
		n = max(n, s.Generation)
	}
	return n
}

// place names a call as the run page does: its key, with "g<n>/" in front
// when the run has more than one generation, since each generation numbers
// its calls from 0.
func place(generations, generation int, key string) string {
	if generations <= 1 {
		return key
	}
	return "g" + strconv.Itoa(generation) + "/" + key
}

// namer names calls so no two effects share a name: a call of an older
// attempt of its generation gets "a<n>/" before its key ("a1/mail#0"), since
// a reset runs the same keys again; one Skip then never covers two.
type namer struct {
	gens int
	last map[int]int // the newest attempt of each generation
}

func namerOf(v journal.View) namer {
	n := namer{gens: generations(v), last: map[int]int{v.Generation: max(v.Attempt, 1)}}
	for _, s := range v.Past {
		n.last[s.Generation] = max(n.last[s.Generation], s.Attempt, 1)
	}
	return n
}

// name is a call's name; attempt is 0 for the current stretch.
func (n namer) name(generation, attempt int, key string) string {
	if attempt > 0 && attempt < n.last[generation] {
		key = "a" + strconv.Itoa(attempt) + "/" + key
	}
	return place(n.gens, generation, key)
}

// gaps refuses every ended generation whose effects cannot be told (design
// 4.7, 4.18): one retention pruned that did something or started a child, by
// the line it left, and one the view does not hold at all. Undo fails closed
// until Skip names it ("g<n>", or "g<n>/a<m>" in an older attempt). A
// generation that did nothing is covered, and so is one that a done
// compensation of a Call above speaks for, unless it had started a child, whose
// own effects cannot be told.
func (p *planner) gaps(v journal.View, prefix string) {
	n := namerOf(v)
	kept := map[int]bool{}
	for _, s := range v.Past {
		kept[s.Generation] = true
		if l := s.Pruned; l != nil && (l.Children > 0 || l.Stood && p.words.of(v.Run, s.Generation, s.Attempt, "") != journal.UndoneDone) {
			path := prefix + "g" + strconv.Itoa(s.Generation)
			if a := max(s.Attempt, 1); a < n.last[s.Generation] {
				path += "/a" + strconv.Itoa(a)
			}
			p.refuse(path, "generation "+strconv.Itoa(s.Generation)+" of run "+string(v.Run)+" was pruned: its effects cannot be told")
		}
	}
	for g := 1; g <= n.gens; g++ {
		if g != v.Generation && !kept[g] {
			p.refuse(prefix+"g"+strconv.Itoa(g), "generation "+strconv.Itoa(g)+" of run "+string(v.Run)+" is not kept: its effects cannot be told")
		}
	}
}

// records lists the run's calls in every kept attempt and generation, in the
// order the store created them.
func (p *planner) records(v journal.View) []rec {
	var out []rec
	n := namerOf(v)
	keep := func(r journal.Record, instance string, stretch, gen, attempt int) {
		if r.Kind != journal.KindSignal && r.Kind != journal.KindEvent {
			out = append(out, rec{Record: r, instance: instance, moved: stretch > 0, stretch: stretch, name: n.name(gen, stretch, r.Key), word: p.words.of(v.Run, gen, attempt, r.Key)})
		}
	}
	for _, s := range v.Past {
		for _, r := range s.Records {
			keep(r, s.Instance, max(s.Attempt, 1), s.Generation, s.Attempt)
		}
	}
	for _, r := range v.Records {
		if r.Input == nil {
			r.Input = v.Inputs[r.Key]
		}
		keep(r, v.Instance, 0, v.Generation, v.Attempt)
	}
	slices.SortStableFunc(out, func(a, b rec) int { return cmp.Compare(a.Seq, b.Seq) })
	return out
}
