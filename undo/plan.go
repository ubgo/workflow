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
	"strings"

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
	v, err := store.View(ctx, target)
	if err != nil {
		return plan{}, err
	}
	at := stamps{target: stampOf(v)}
	if err := parentAllows(ctx, store, v, at); err != nil {
		return plan{}, err
	}
	if v.Dry {
		return plan{}, fmt.Errorf("%w: run %s is a rehearsal: its effects never happened", workflow.ErrMisuse, target)
	}
	if !v.Status.Stopped() {
		return plan{}, fmt.Errorf("%w: run %s is %s: it may still make effects; undo a run that ended, failed or changed", workflow.ErrMisuse, target, v.Status)
	}
	p := &planner{ctx: ctx, store: store, byName: byName, skip: skip, problems: map[string]string{}, seen: map[journal.RunID]bool{target: true}, at: at}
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

// parentAllows refuses a child run whose ancestors may still act on it or
// have acted on it: an ancestor that has not stopped may compensate the
// Call that leads down to it later, and a compensation of that Call that is
// done or unknown already undid (or may have undone) everything under it,
// so undoing it here would reverse it twice. Undo the topmost ancestor
// instead, which knows the saga link. Every ancestor is stamped with the
// plan, so one that moves stops the undo too.
func parentAllows(ctx context.Context, store journal.InlineStore, v journal.View, at stamps) error {
	for cur := v; cur.Parent != nil; {
		pv, err := store.View(ctx, cur.Parent.Run)
		if errors.Is(err, journal.ErrNotFound) {
			return &NotCoveredError{msg: fmt.Sprintf("run %s is under run %s, which is no longer kept: its compensations cannot be told", v.Run, cur.Parent.Run)}
		}
		if err != nil {
			return err
		}
		if err := linkAllows(v.Run, cur.Run, pv); err != nil {
			return err
		}
		at[pv.Run] = stampOf(pv)
		cur = pv
	}
	return nil
}

// linkAllows checks the link from pv down to its child run child, on the
// way to target.
func linkAllows(target, child journal.RunID, pv journal.View) error {
	if !pv.Status.Stopped() {
		return fmt.Errorf("%w: run %s is under run %s, which is %s and may still compensate it; undo once it stopped", workflow.ErrMisuse, target, pv.Run, pv.Status)
	}
	recs := records(pv)
	state := compensations(recs)
	var err error
	linked := false
	links := func(ls []journal.ChildLink, instance string, stretch int) {
		for _, l := range ls {
			if l.Run != child {
				continue
			}
			linked = true
			for i, r := range recs {
				if r.Key != l.Record || r.instance != instance || r.stretch != stretch || (r.Kind != journal.KindCall && r.Kind != journal.KindSpawn) {
					continue
				}
				switch {
				case r.Compensates != "":
					err = cmp.Or(err, fmt.Errorf("%w: run %s is under a compensation run %s made at %s: it is never undone", workflow.ErrMisuse, target, pv.Run, r.Key))
				case state[i] != none:
					err = cmp.Or(err, fmt.Errorf("%w: a compensation in run %s of %s, above run %s, is %s: undo the topmost run instead, or its effects are undone twice", workflow.ErrMisuse, pv.Run, r.Key, target, outcomeName(state[i])))
				}
			}
		}
	}
	for _, st := range pv.Past {
		links(st.Children, st.Instance, max(st.Attempt, 1))
	}
	links(pv.Children, pv.Instance, 0)
	if !linked && slices.ContainsFunc(pv.Past, func(s journal.Stretch) bool { return s.Pruned != nil && s.Pruned.Children > 0 }) {
		return &NotCoveredError{msg: fmt.Sprintf("run %s is under run %s, whose generation that started it was pruned: its compensations cannot be told", target, pv.Run)}
	}
	return err
}

func outcomeName(o outcome) string {
	if o == journal.UndoneDone {
		return "done"
	}
	return "unknown"
}

// stamps holds, for the target and every child the plan read, a digest of
// what the run held then: its status, generation and attempt, and every
// record's key, status, order and tries. A resume that ends where it began
// still adds or changes records, so it changes the digest.
type stamps map[journal.RunID]string

func stampOf(v journal.View) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s|%d|%d|%d|%d|%s|%s|%d\n", v.Status, v.Generation, v.Attempt, len(v.Past), len(v.Children), v.BodyKey, v.BodyEnd, v.BodyTries)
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
	ctx      context.Context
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
	moved    bool   // in an old attempt's or ended generation's history
	stretch  int    // the attempt of the stretch it sits in; 0 when current
	name     string // its place as the run page names it: "charge#0", "g2/charge#0"
	kept     bool   // a reset kept it as it stands (KeepCompensated): no compensation undid it
	effect   string // a keyed effect's request and key index; "" for one success
}

// block is a run of steps that sits at one place in the run's order.
type block struct {
	seq   int64
	steps []step
}

// walk plans one run: its own Do effects and, at the place of the Call or
// Spawn that started them, its children's.
func (p *planner) walk(v journal.View, prefix string) ([]step, error) {
	p.gaps(v, prefix)
	recs := records(v)
	state := compensations(recs)
	for _, name := range bodies(v) {
		p.refuse(prefix+name, "the body of run "+string(v.Run)+" did its work, or may have, outside any saved call")
	}
	for _, name := range passedRuns(recs, state) {
		if !p.skip[prefix+name] {
			p.passed = append(p.passed, prefix+name)
		}
	}
	var blocks []block
	add := func(r rec) {
		blocks = append(blocks, block{seq: r.Seq, steps: []step{p.stepOf(v, r, prefix)}})
	}
	for _, group := range requests(recs) {
		p.doEffects(v, prefix, recs, group, state, add)
	}
	children, err := p.children(v, prefix, recs, state)
	if err != nil {
		return nil, err
	}
	blocks = append(blocks, children...)
	slices.SortStableFunc(blocks, func(a, b block) int { return cmp.Compare(b.seq, a.seq) })
	var out []step
	for _, b := range blocks {
		out = append(out, b.steps...)
	}
	return out, nil
}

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
// generation that did nothing is covered.
func (p *planner) gaps(v journal.View, prefix string) {
	n := namerOf(v)
	kept := map[int]bool{}
	for _, s := range v.Past {
		kept[s.Generation] = true
		if l := s.Pruned; l != nil && (l.Stood || l.Children > 0) {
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
func records(v journal.View) []rec {
	var out []rec
	n := namerOf(v)
	keep := func(r journal.Record, instance string, stretch, gen int, kept []string) {
		if r.Kind != journal.KindSignal && r.Kind != journal.KindEvent {
			out = append(out, rec{Record: r, instance: instance, moved: stretch > 0, stretch: stretch, name: n.name(gen, stretch, r.Key), kept: slices.Contains(kept, r.Key)})
		}
	}
	for _, s := range v.Past {
		for _, r := range s.Records {
			keep(r, s.Instance, max(s.Attempt, 1), s.Generation, s.Kept)
		}
	}
	for _, r := range v.Records {
		if r.Input == nil {
			r.Input = v.Inputs[r.Key]
		}
		keep(r, v.Instance, 0, v.Generation, nil)
	}
	slices.SortStableFunc(out, func(a, b rec) int { return cmp.Compare(a.Seq, b.Seq) })
	return out
}

// outcome of one compensation as undo counts it; "" is none (a definite no,
// or an operator who said the effect stands).
type outcome = journal.Undone

const none outcome = ""

// compensations is the compensation state of each record that a compensating
// call links back to, by its index in recs: unknown when any of its
// compensating requests may or may not have undone it, else done when any did.
func compensations(recs []rec) map[int]outcome {
	type entry struct {
		out     outcome
		attempt int // a mark's: the compensating records up to it are in it
		mark    bool
	}
	by := map[int]map[string]*entry{}
	at := func(i int) map[string]*entry {
		if by[i] == nil {
			by[i] = map[string]*entry{}
		}
		return by[i]
	}
	for i, e := range recs {
		for _, m := range e.Compensation {
			o := m.Outcome
			if o == journal.UndoneSettled {
				o = none
			}
			at(i)[m.Request] = &entry{out: o, attempt: m.Attempt, mark: true}
		}
	}
	for _, c := range recs {
		if c.Compensates == "" {
			continue
		}
		t := targetOf(recs, c)
		if t < 0 {
			continue
		}
		req := cmp.Or(c.Request, c.Key+"~a"+strconv.Itoa(c.Attempt))
		o := none
		switch {
		case c.Status == journal.StatusDone:
			o = journal.UndoneDone
		case c.Unknown():
			o = journal.UndoneUnknown
		}
		x := at(t)[req]
		switch {
		case x == nil:
			at(t)[req] = &entry{out: o}
		case x.mark && c.Attempt <= x.attempt: // the mark already holds it
		case x.out == journal.UndoneDone: // done once is done
		case o == none && x.out == journal.UndoneUnknown:
			x.out = none
		default:
			x.out = o
		}
	}
	state := map[int]outcome{}
	for i, reqs := range by {
		s := none
		for _, x := range reqs {
			if x.out == journal.UndoneUnknown {
				s = journal.UndoneUnknown
				break
			}
			if x.out == journal.UndoneDone {
				s = journal.UndoneDone
			}
		}
		state[i] = s
	}
	// An effect a reset kept with KeepCompensated stands, whatever its
	// compensations did (design 4.7), as a settled mark says.
	for i, r := range recs {
		if r.kept {
			delete(state, i)
		}
	}
	return state
}

// targetOf is the record c compensates: the one with that key that was
// current when c was created, the newest created before it.
func targetOf(recs []rec, c rec) int {
	t := -1
	for i, r := range recs {
		if r.Seq >= c.Seq {
			break
		}
		if r.Key == c.Compensates && r.instance == c.instance {
			t = i
		}
	}
	return t
}

// requests groups the run's Do effects by the request they made, each group
// in creation order. A compensating call is never undone, and a read or a
// call with no effect (a rate-limit take, a health wait) leaves nothing to
// undo.
func requests(recs []rec) [][]int {
	idx := map[string]int{}
	var out [][]int
	for i, r := range recs {
		if r.Kind != journal.KindDo || r.Compensates != "" || r.ReadOnly || r.NoEffect {
			continue
		}
		id := cmp.Or(r.Request, r.instance+"/"+r.Key+"~a"+strconv.Itoa(r.Attempt))
		n, ok := idx[id]
		if !ok {
			n = len(out)
			idx[id] = n
			out = append(out, nil)
		}
		out[n] = append(out[n], i)
	}
	return out
}

// doEffects plans the effects of one request. A keyed action's successes
// under one key are one effect; any other action's are one each.
func (p *planner) doEffects(v journal.View, prefix string, recs []rec, group []int, state map[int]outcome, add func(rec)) {
	first := recs[group[0]]
	path := func(r rec) string { return prefix + r.name }
	keyed := slices.ContainsFunc(group, func(i int) bool { return recs[i].Keyed })
	// told refuses every try that may be an effect, each by its own name, so
	// a Skip of one never passes over another.
	told := func(why string) {
		for _, i := range group {
			if r := recs[i]; r.Status == journal.StatusDone || r.Unknown() {
				p.refuse(path(r), r.Action+", "+string(r.Status)+": "+why)
			}
		}
	}
	if keyed && slices.ContainsFunc(group, func(i int) bool { return !recs[i].Keyed }) {
		told("keyed in some tries and not in others, so its effects cannot be counted")
		return
	}
	if !keyed {
		for _, i := range group {
			p.effect(recs[i], path(recs[i]), state[i], add)
		}
		return
	}
	// The key each try was sent under: a reset raises the decline count after
	// moving a definite no, or an effect a done compensation undid.
	byKey := map[int][]int{}
	var keys []int
	j := 0
	for _, i := range group {
		r := recs[i]
		if _, ok := byKey[j]; !ok {
			keys = append(keys, j)
		}
		byKey[j] = append(byKey[j], i)
		if r.moved && (r.Declined() || state[i] == journal.UndoneDone) {
			j++
		}
	}
	done, unknown := 0, false
	for _, i := range group {
		if recs[i].Status == journal.StatusDone {
			done++
		} else if recs[i].Unknown() {
			unknown = true
		}
	}
	// The count does not match (an operator's NextKey leaves no trace): a
	// success covers another try only when both are known to share a key.
	if j != v.Declines[first.Request] && (done > 1 || done > 0 && unknown) {
		// The recovery of a NextKey reset: the caller dealt by hand with
		// every try that may have happened, and one success stands. That
		// success is its own effect. With two successes, a Skip of one may
		// name the other's effect too, so they stay refused.
		if done == 1 && !slices.ContainsFunc(group, func(i int) bool { return recs[i].Unknown() && !p.skip[path(recs[i])] }) {
			for _, i := range group {
				if r := recs[i]; r.Status == journal.StatusDone {
					// Named as the plan before the reset named it, so an
					// effect undone then is not undone again.
					r.effect = keyedEffect(first, r.Seq)
					p.effect(r, path(r), state[i], add)
				}
			}
			return
		}
		told("the keys its tries were sent under cannot be told (a reset gave it a new key)")
		return
	}
	for _, k := range keys {
		in := byKey[k]
		newest, oldest := -1, -1
		s := none
		for _, i := range in {
			if recs[i].Status == journal.StatusDone {
				newest = i
				if oldest < 0 || recs[i].Seq < recs[oldest].Seq {
					oldest = i
				}
			}
			switch state[i] {
			case journal.UndoneUnknown:
				s = journal.UndoneUnknown
			case journal.UndoneDone:
				if s == none {
					s = journal.UndoneDone
				}
			}
		}
		if newest < 0 {
			last := recs[in[len(in)-1]]
			if last.Unknown() {
				p.refuse(path(last), last.Action+", "+string(last.Status)+": may have happened")
			}
			continue
		}
		r := recs[newest]
		r.effect = keyedEffect(first, recs[oldest].Seq)
		p.effect(r, path(r), s, add)
	}
}

// keyedEffect names one keyed effect from what never changes once it is
// saved: its request and the order of the first success under its key. A
// reset that runs the call again under the same key, or a NextKey after
// which the key index cannot be told, reaches the same undo run.
func keyedEffect(first rec, seq int64) string {
	return cmp.Or(first.Request, first.instance+"/"+first.Key) + "\x00@" + strconv.FormatInt(seq, 10)
}

// effect plans one success, or one try whose outcome is unknown.
func (p *planner) effect(r rec, path string, s outcome, add func(rec)) {
	switch {
	case r.Status != journal.StatusDone:
		if r.Unknown() {
			p.refuse(path, r.Action+", "+string(r.Status)+": may have happened")
		}
	case s == journal.UndoneDone: // its compensation undid it
	case s == journal.UndoneUnknown:
		p.refuse(path, r.Action+": its compensation may or may not have undone it")
	case !r.Keyed && (r.Tries > 1 || len(r.TryErrs) > 0 || r.Reclaims > 0):
		// A try that failed or whose worker crashed may have made an effect
		// of its own, and without a key nothing ties it to this success.
		p.refuse(path, r.Action+": an earlier try failed or its worker crashed, and the action is not keyed, so that try may have made an effect too")
	case p.skip[path]:
	case p.byName[r.Action] == nil:
		p.refuse(path, r.Action+", finished, no undo given")
	case len(r.Input) == 0 || len(r.Output) == 0:
		p.refuse(path, r.Action+": its saved input or result is no longer kept")
	case !p.canOpen(r.Codec) || !p.canOpen(r.OutputCodec()):
		p.refuse(path, r.Action+": its payloads are sealed by a codec this store does not have")
	default:
		add(r)
	}
}

// canOpen reports whether the undo can open payloads saved with the codec
// name, as decoder does: checked while planning, so no undo starts that would
// stop halfway.
func (p *planner) canOpen(name string) bool {
	if name == "" || name == journal.JSONCodec {
		return true
	}
	c := journal.CodecOf(p.store)
	return c != nil && c.Name() == name
}

// children plans each child run a Call or Spawn of this run started, once,
// at the place of the newest record that started it.
func (p *planner) children(v journal.View, prefix string, recs []rec, state map[int]outcome) ([]block, error) {
	type found struct {
		link journal.ChildLink
		at   int    // index in recs of the newest Call or Spawn, -1 when gone
		all  []int  // every Call or Spawn record that reached the run, in any attempt
		name string // the newest link's place: "pay#0", "g2/pay#0"
	}
	var order []journal.RunID
	byRun := map[journal.RunID]found{}
	// look finds each link's Call or Spawn in the stretch that holds the
	// link: same instance and attempt (stretch 0 is the current one).
	names := namerOf(v)
	look := func(links []journal.ChildLink, instance string, stretch, gen int) {
		for _, l := range links {
			at := -1
			for i, r := range recs {
				if r.Key == l.Record && r.instance == instance && r.stretch == stretch && (r.Kind == journal.KindCall || r.Kind == journal.KindSpawn) {
					at = i
				}
			}
			prev, ok := byRun[l.Run]
			if !ok {
				order = append(order, l.Run)
			}
			all := prev.all
			if at >= 0 {
				all = append(all, at)
			}
			if !ok || at >= 0 && (prev.at < 0 || recs[at].Seq > recs[prev.at].Seq) {
				prev = found{link: l, at: at, name: names.name(gen, stretch, l.Record)}
			}
			prev.all = all
			byRun[l.Run] = prev
		}
	}
	for _, s := range v.Past {
		look(s.Children, s.Instance, max(s.Attempt, 1), s.Generation)
	}
	look(v.Children, v.Instance, 0, v.Generation)
	var out []block
	for _, run := range order {
		f := byRun[run]
		if p.seen[run] {
			continue
		}
		p.seen[run] = true
		path := prefix + f.name + "/"
		var seq int64
		if f.at >= 0 {
			r := recs[f.at]
			seq = r.Seq
			if r.Kind == journal.KindSpawn {
				path += itemOf(f.link.Identity) + "/"
			}
		}
		// The child's state is its request's, over the compensations of every
		// Call or Spawn that reached it, in any attempt: one done compensation
		// undid all of it; else one unknown leaves it untold.
		done, unknown := false, false
		for _, i := range f.all {
			switch state[i] {
			case journal.UndoneDone:
				done = true
			case journal.UndoneUnknown:
				unknown = true
			}
		}
		// A child a compensating Call or Spawn started is the compensation
		// itself: never undone (design 4.7).
		comp := len(f.all) > 0 && !slices.ContainsFunc(f.all, func(i int) bool { return recs[i].Compensates == "" })
		if done || comp {
			continue
		}
		if unknown {
			p.refuse(prefix+f.name, "its compensation may or may not have undone child run "+string(run))
			continue
		}
		cv, err := p.store.View(p.ctx, run)
		if errors.Is(err, journal.ErrNotFound) {
			p.refuse(path[:len(path)-1], "child run "+string(run)+" is no longer kept")
			continue
		}
		if err != nil {
			return nil, err
		}
		if !cv.Status.Stopped() { // a detached or spawned child may still be running
			return nil, fmt.Errorf("%w: child run %s (%s) is %s: it may still make effects; undo once it stopped", workflow.ErrMisuse, run, path[:len(path)-1], cv.Status)
		}
		if cv.Dry {
			p.refuse(path[:len(path)-1], "child run "+string(run)+" is a rehearsal")
			continue
		}
		p.at[run] = stampOf(cv)
		steps, err := p.walk(cv, path)
		if err != nil {
			return nil, err
		}
		out = append(out, block{seq: seq, steps: steps})
	}
	return out, nil
}

// itemOf is a Spawn child's item key, "<hash>#<n>", from its identity.
func itemOf(identity string) string { return identity[strings.LastIndexByte(identity, '/')+1:] }

// stepOf is the undo step of one success.
func (p *planner) stepOf(v journal.View, r rec, prefix string) step {
	id := "s\x00" + r.Key + "\x00" + strconv.FormatInt(r.Seq, 10) // one success
	if r.effect != "" {
		id = "k\x00" + r.effect // every success under one key
	}
	h := sha256.Sum256([]byte(string(v.Run) + "\x00" + id))
	return step{
		ID: "undo-" + hex.EncodeToString(h[:8]), Path: prefix + r.name, Action: r.Action,
		Run: v.Run, RunKey: v.Key, Flow: v.Flow, Labels: v.Labels, Key: r.Key,
		Codec: r.Codec, OutCodec: r.OutputCodec(), Input: r.Input, Output: r.Output,
	}
}
