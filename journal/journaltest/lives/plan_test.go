package lives_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The table of who charged and what came after it, for the plan of a reset. Every
// combination is played on real runs against a till that counts. Then each reset that an
// operator can ask for is planned, and also made, on a copy of the store and the till,
// with the same inputs and with others. A charge that stood and has another beside it now
// must be in the plan. A story is a list of picks, as in the table of package undo.

// placeOfPay is where the flow stands that charges.
type placeOfPay string

const (
	inOrder     placeOfPay = "order"            // the run itself
	inChild     placeOfPay = "child"            // its Call
	inItem      placeOfPay = "item"             // two items of its Spawn
	inGrand     placeOfPay = "grandchild"       // a Call of its Call
	inGrandItem placeOfPay = "child's item"     // two items of the Spawn of its Call
	inItemsKid  placeOfPay = "child of an item" // a Call of the two items of its Spawn
)

// planStory is one combination.
type planStory struct {
	want  []int      // the picks to make, by their order; past the end the first option
	any   *rand.Rand // picks in the place of want
	made  []int
	sizes []int
	log   []string

	place placeOfPay
	keyed bool // the charge sends a key
	gens  int  // the generations of the flow that charges
	other bool // a second card is charged when the first one failed
	small bool // without a lost answer to a charge that was not made: no history can tell it from one that was

	table  *runTable
	till   []*charged
	size   map[string]int // by level: what its input is made from
	starts map[string]int // by level: how often its body began
	future string         // not "": no pick is made any more, and all goes well with another input at this level
	crash  context.CancelFunc
	alone  bool // the child was reset by itself
}

// charged is one charge as the till has it.
type charged struct {
	call       string // card, or other for the second card
	key        string
	run        journal.RunID
	item       string
	generation int
	tries      []int // the attempts of the run that asked for it
	answered   bool
}

// runTable keeps the runs as text, so a copy of it is a copy of the store.
type runTable struct {
	mu   sync.Mutex
	runs map[journal.RunID][]byte
}

// tableTx reads and saves the runs of one Update.
type tableTx struct {
	in   map[journal.RunID][]byte
	open map[journal.RunID]*journal.RunState
}

func (t *runTable) Update(_ context.Context, fn func(journal.Tx) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	tx := tableTx{t.runs, map[journal.RunID]*journal.RunState{}}
	if err := fn(tx); err != nil {
		return err
	}
	for id, st := range tx.open {
		b, err := json.Marshal(st)
		if err != nil {
			return err
		}
		t.runs[id] = b
	}
	return nil
}

func (tx tableTx) Run(id journal.RunID) (*journal.RunState, error) {
	if st := tx.open[id]; st != nil {
		return st, nil
	}
	b, ok := tx.in[id]
	if !ok {
		return nil, nil
	}
	st := &journal.RunState{}
	if err := json.Unmarshal(b, st); err != nil {
		return nil, err
	}
	tx.open[id] = st
	return st, nil
}

func (tx tableTx) Create(st *journal.RunState) error {
	tx.open[st.Run] = st
	return nil
}

func (st *planStory) store() *journal.MemoryJournal {
	return &journal.MemoryJournal{Store: journal.NewStore(st.table, journal.StoreOptions{})}
}

// after is a copy of the story as it stands, in which all goes well from here on.
func (st *planStory) after(change string) *planStory {
	out := *st
	out.future, out.table, out.size, out.starts = change, &runTable{runs: maps.Clone(st.table.runs)}, maps.Clone(st.size), maps.Clone(st.starts)
	out.till, out.log = nil, nil
	for _, p := range st.till {
		c := *p
		c.tries = slices.Clone(p.tries)
		out.till = append(out.till, &c)
	}
	return &out
}

func (st *planStory) pick(what string, options ...string) string {
	if st.future != "" {
		return options[0]
	}
	i, n := len(st.made), 0
	if st.any != nil {
		n = st.any.Intn(len(options))
	} else if i < len(st.want) {
		n = st.want[i]
	}
	st.made, st.sizes = append(st.made, n), append(st.sizes, len(options))
	st.log = append(st.log, what+": "+options[n])
	return options[n]
}

// next is the story after this one, nil after the last.
func (st *planStory) next() []int {
	for i, n := range slices.Backward(st.made) {
		if n+1 < st.sizes[i] {
			return append(slices.Clone(st.made[:i]), n+1)
		}
	}
	return nil
}

// stock is the first call of a flow. After a reset it may say no, or have another size.
func (st *planStory) stock(ctx workflow.Ctx, level, in string) (string, error) {
	st.starts[level]++
	again := st.starts[level] > 1
	return workflow.Run(ctx, "stock", func(context.Context) (string, error) {
		if again && st.future != level {
			switch st.pick(level+" starts again", "with the same size", "with another size", "sold out") {
			case "with another size":
				st.size[level]++
			case "sold out":
				return "", workflow.Permanent(errors.New("sold out"))
			}
		} else if again {
			st.size[level]++
		}
		if st.crash != nil && level == "order" {
			st.crash()
			return "", errors.New("the process died")
		}
		return in + " size " + strconv.Itoa(st.size[level]), nil
	}, workflow.ReadOnly())
}

// charge is the till's side of a charge.
func (st *planStory) charge(ctx context.Context, info workflow.RunInfo, call, item string) (string, error) {
	key := ""
	if st.keyed {
		key, _ = workflow.CallKey(ctx)
	}
	var known *charged
	for _, p := range st.till {
		if key != "" && p.key == key {
			known = p
		}
	}
	options := []string{"made", "lost", "no"}
	if !st.small {
		options = append(options, "lost and not made")
	}
	if known != nil && !known.answered {
		options = []string{"made", "lost"}
	}
	answer := "made"
	if item != "b" { // the second item of a Spawn always pays
		answer = st.pick(fmt.Sprintf(call+" in attempt %d, generation %d", info.Attempt, info.Generation), options...)
	}
	if known == nil && (answer == "made" || answer == "lost") {
		known = &charged{call: call, key: key, run: info.Ref.ID, item: item, generation: info.Generation}
		st.till = append(st.till, known)
	}
	if known != nil {
		known.tries = append(known.tries, info.Attempt)
	}
	switch answer {
	case "made":
		known.answered = true
		return "paid", nil
	case "no":
		return "", workflow.Permanent(errors.New("declined"))
	}
	return "", errors.New("no answer")
}

// chargeOnce is the charge as an action.
type chargeOnce struct {
	st   *planStory
	info workflow.RunInfo
	call string
	item string
}

func (chargeOnce) Name() string { return "charge" }
func (chargeOnce) Keyed() bool  { return true }
func (a chargeOnce) Run(ctx context.Context, _ string) (string, error) {
	return a.st.charge(ctx, a.info, a.call, a.item)
}

// card makes the charge of a flow.
func (st *planStory) card(ctx workflow.Ctx, in, item string) error {
	info := workflow.Info(ctx)
	v, err := st.view(info.Ref.ID)
	if err != nil {
		return err
	}
	info.Attempt = v.Attempt // the body is not told
	pay := func(call string) error {
		if st.keyed {
			_, err = workflow.Do(ctx, call, chargeOnce{st, info, call, item}, in)
		} else {
			_, err = workflow.Run(ctx, call, func(ctx context.Context) (string, error) { return st.charge(ctx, info, call, item) })
		}
		return err
	}
	if err := pay("card"); err == nil || !st.other {
		return err
	}
	return pay("other")
}

func itemOf(in string) string {
	item, _, _ := strings.Cut(in, " ")
	return item
}

// flows are the order and what it calls.
func (st *planStory) flows() workflow.Flow[string, string] {
	var pay workflow.Flow[string, string]
	pay = workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
		item := itemOf(in)
		what := in
		if item != "b" {
			var err error
			if what, err = st.stock(ctx, "pay", in); err != nil {
				return "", err
			}
		}
		if err := st.card(ctx, what, item); err != nil {
			return "", err
		}
		if workflow.Info(ctx).Generation < st.gens {
			return "", pay.ContinueAsNew(ctx, in)
		}
		if item != "b" && st.pick("the flow that charged ends", "done", "failed") == "failed" {
			return "", errors.New("the parcel is lost")
		}
		return "paid", nil
	})
	below := func(ctx workflow.Ctx, in string, child workflow.Flow[string, string], spawns bool) error {
		if !spawns {
			_, err := workflow.Call(ctx, "part", child, in)
			return err
		}
		g, err := workflow.Spawn(ctx, "parts", child, []string{"a of " + in, "b of " + in})
		if err != nil {
			return err
		}
		all, err := workflow.Wait(ctx, "all", g.Done())
		if err == nil && all.Failed > 0 {
			err = errors.New("a part failed")
		}
		return err
	}
	mid := workflow.Define("mid", func(ctx workflow.Ctx, in string) (string, error) {
		if itemOf(in) != "b" {
			var err error
			if in, err = st.stock(ctx, "mid", in); err != nil {
				return "", err
			}
		}
		return "", below(ctx, in, pay, st.place == inGrandItem)
	})
	return workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		in, err := st.stock(ctx, "order", "order")
		if err != nil {
			return "", err
		}
		switch st.place {
		case inOrder:
			err = st.card(ctx, in, "a")
		case inChild, inItem:
			err = below(ctx, in, pay, st.place == inItem)
		default:
			err = below(ctx, in, mid, st.place == inItemsKid)
		}
		return "", errors.Join(err, workflow.Permanent(errors.New("no courier")))
	})
}

// run starts the order or goes on with it.
func (st *planStory) run(more ...workflow.InlineOption) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if st.crash != nil {
		st.crash = cancel
	}
	_, err := workflow.RunInline(ctx, st.flows(), "", append(more, workflow.Store(st.store()), workflow.RunIDOf("o"))...)
	return err
}

func (st *planStory) view(run journal.RunID) (journal.View, error) {
	return st.store().View(context.Background(), run)
}

// call is the key of the call that the order pays through.
func (st *planStory) call() string {
	switch st.place {
	case inOrder:
		return "card#0"
	case inItem, inItemsKid:
		return "parts#0"
	}
	return "part#0"
}

// play runs the order and resets it as often as the story says.
func (st *planStory) play(resets int) {
	_ = st.run()
	for range resets {
		options := []string{"leaves it", "resets", "resets with a new key"}
		if st.place == inItem || st.place == inItemsKid {
			options = append(options, "resets with a new key for one item")
		}
		if st.place == inGrand || st.place == inGrandItem {
			options = append(options, "gives the child of the child a new key")
		}
		before, _ := st.view("o")
		var err error
		switch st.pick("operator", options...) {
		case "leaves it":
			return
		case "resets":
			err = st.run(workflow.ResetFrom("~start"))
		case "resets with a new key":
			err = st.run(workflow.ResetFrom("~start"), workflow.NextKey(st.call()))
		case "resets with a new key for one item":
			err = st.run(workflow.ResetFrom("~start"), workflow.NextKey(st.firstItem(before)))
		default:
			err = st.resetBelow(before)
		}
		if now, _ := st.view("o"); now.Attempt == before.Attempt {
			st.log = append(st.log, fmt.Sprintf("refused: %.300v", err))
			return
		}
	}
}

// firstItem is the item "a" as NextKey names it.
func (st *planStory) firstItem(v journal.View) string {
	for _, s := range append(slices.Clone(v.Past), journal.Stretch{Children: v.Children}) {
		for _, l := range s.Children {
			if c, err := st.view(l.Run); err == nil && strings.HasPrefix(string(c.Input), `"a of`) {
				return st.call() + "/" + journal.ItemName(l.Identity)
			}
		}
	}
	return st.call()
}

// resetBelow resets the order, whose process dies before it comes to its child. Then
// nobody has taken the child's end, and it is reset alone, with a new key for its call.
func (st *planStory) resetBelow(v journal.View) error {
	child := journal.RunID("")
	for _, s := range append(slices.Clone(v.Past), journal.Stretch{Children: v.Children}) {
		for _, l := range s.Children {
			child = l.Run
		}
	}
	if child == "" {
		return errors.New("there is no child")
	}
	st.crash = func() {}
	err := st.run(workflow.ResetFrom("~start"))
	st.crash = nil
	next := "part#0"
	if st.place == inGrandItem {
		next = "parts#0"
	}
	if _, rerr := st.reset(child, journal.ResetRequest{From: journal.FromStart, NextKey: []string{next}}); rerr != nil {
		st.log = append(st.log, fmt.Sprintf("the child refused: %.300v", rerr))
	} else {
		st.alone = true
	}
	return errors.Join(err, st.run())
}

// reset makes a reset and runs nothing.
func (st *planStory) reset(run journal.RunID, req journal.ResetRequest) (journal.View, error) {
	ctx, store := context.Background(), st.store()
	b, err := store.Begin(ctx, journal.BeginRequest{Run: run, Operator: true})
	if err != nil {
		return journal.View{}, err
	}
	req.Inline = true
	if _, err := store.Reset(ctx, run, b.Lease, req); err != nil {
		return journal.View{}, err
	}
	return store.View(ctx, run)
}

// untold plans each reset of the order that an operator can ask for, and makes it on a
// copy. It returns the first charge that the reset makes again, or puts another beside,
// and that the plan does not name.
func (st *planStory) untold(count map[string]int) string {
	v, err := st.view("o")
	if err != nil {
		return err.Error()
	}
	from := []string{journal.FromStart}
	for _, r := range v.Records {
		if r.RunsOrWaits() {
			from = append(from, r.Key)
		}
	}
	next := [][]string{nil, {st.call()}}
	if st.place == inItem || st.place == inItemsKid {
		next = append(next, []string{st.firstItem(v)})
	}
	for _, f := range from {
		for _, n := range next {
			for _, keep := range []bool{false, true} {
				req := journal.ResetRequest{From: f, NextKey: n, KeepDone: keep}
				p, err := journal.PlanReset(v, req, st.view)
				if err != nil {
					count["refused plans"]++
					continue
				}
				count["plans"]++
				for _, change := range st.levels() {
					if w := st.missing(v, p, req, change, count); w != "" {
						return w
					}
				}
			}
		}
	}
	return ""
}

// levels are the flows whose size another try may change; "none": all stay as they were.
func (st *planStory) levels() []string {
	switch st.place {
	case inOrder:
		return []string{"none", "order"}
	case inChild, inItem:
		return []string{"none", "order", "pay"}
	}
	return []string{"none", "order", "mid", "pay"}
}

func (st *planStory) missing(v journal.View, p journal.ResetPlan, req journal.ResetRequest, change string, count map[string]int) string {
	then := st.after(change)
	if _, err := then.reset("o", req); err != nil {
		return fmt.Sprintf("%+v has a plan and is refused: %v", req, err)
	}
	_ = then.run()
	for i, old := range st.till {
		beside := slices.ContainsFunc(then.till[len(st.till):], func(c *charged) bool { return c.item == old.item && c.generation == old.generation })
		if !beside {
			continue
		}
		count["made again"]++
		if !st.names(v, p, old) {
			return fmt.Sprintf("%s changes, KeepDone %v, NextKey %v: a plan does not name a charge that stands and is made again\n"+
				"    charge %d of %+v\n    from %s: notes %q\n    unknown %q, again %+v",
				change, req.KeepDone, len(req.NextKey) > 0, i, *old, req.From, p.Notes, p.Unknown, p.Again)
		}
	}
	return ""
}

// names reports whether the plan tells of the charge: by its call among those that run
// again, or in a line of its own.
func (st *planStory) names(v journal.View, p journal.ResetPlan, c *charged) bool {
	lines := slices.Concat(p.Notes, p.Unknown)
	if c.run == "o" {
		for _, r := range v.Records {
			sent := st.keyed && v.SentKey(r) == c.key || !st.keyed && (r.Status == journal.StatusDone || !c.answered)
			again := slices.ContainsFunc(p.Again, func(a journal.PlannedCall) bool {
				return a.Key == r.Key && a.NoKey != st.keyed && (a.Status == journal.StatusDone || a.Unknown)
			})
			if r.Key == "card#0" && sent && again {
				return true
			}
		}
		return slices.ContainsFunc(lines, func(l string) bool { return st.speaksOf(l, c, 0) || st.saysNoKey(l, c) })
	}
	behind, top := st.above(c.run)
	replaced := 0
	for _, l := range lines {
		if len(behind) == 0 && st.mayMove(l, c.run) {
			return true
		}
		if !st.speaksOf(l, c, 0) {
			continue
		}
		if at, _, ok := strings.Cut(l, " becomes a new one"); ok {
			if st.isPathOf(at, c.run) && (st.keyed || !c.answered || strings.Contains(l, "is done")) {
				replaced++
			}
			continue
		}
		if len(behind) == 0 {
			v, err := st.view(c.run)
			at, _, _ := strings.Cut(l, ":")
			if err == nil && st.isPathOf(at, c.run) && !strings.Contains(l, "left child") &&
				(st.speaksOf(l, c, newestOf(v, c.generation)) || st.saysNoKey(l, c)) {
				return true
			}
		}
		for _, run := range append(behind, top...) { // a line about a run left behind names it, and all that stands there
			if strings.Contains(l, string(run)) && (moreInLine.MatchString(l) || st.hasItems(l, run, c.run)) {
				return true
			}
		}
	}
	return replaced > 0 && replaced >= st.linesOf(c, lines)
}

// linesOf is how many lines "becomes a new one" have to tell of the charges like this one,
// without the runs that a line about a child left behind names. With a key each charge has
// its line. Without one a run has a line for its newest try, and one more for an older try
// that is done when nobody knows what the newest did.
func (st *planStory) linesOf(like *charged, lines []string) (n int) {
	tries, at := map[journal.RunID][]*charged{}, st.path("o", like.run)
	for _, c := range st.till {
		if c.generation != like.generation || c.run == "o" || (st.generationsOf(c.run) > 1) != (st.generationsOf(like.run) > 1) {
			continue
		}
		if !slices.Equal(st.path("o", c.run), at) { // an item with another input is another item, with its own lines
			continue
		}
		behind, _ := st.above(c.run)
		if !slices.ContainsFunc(lines, func(l string) bool {
			return slices.ContainsFunc(behind, func(r journal.RunID) bool { return strings.Contains(l, string(r)) })
		}) {
			tries[c.run] = append(tries[c.run], c)
		}
	}
	for _, of := range tries {
		done := slices.ContainsFunc(of, func(c *charged) bool { return c.answered })
		switch {
		case st.keyed:
			n += len(of)
		case like.answered && !done: // only lines about what is done count
		case !like.answered && done && !of[len(of)-1].answered:
			n += 2
		default:
			n++
		}
	}
	return n
}

// A line lists the first three things that stand, and says how many more there are.
var moreInLine = regexp.MustCompile(`\d more\b`)

var attemptInLine = regexp.MustCompile(`attempt (\d+)`)

// speaksOf reports whether the line has the call of the charge, and no other attempt than
// one that asked for it. newest is the last attempt that came to its generation, which a
// line without an attempt speaks of; 0: any.
func (st *planStory) speaksOf(line string, c *charged, newest int) bool {
	at := st.callIn(line, c)
	if at == nil {
		return false
	}
	if c.run != "o" && newest == 0 {
		return true
	}
	tries := attemptInLine.FindAllStringSubmatch(line[at[0]:], -1)
	if len(tries) == 0 {
		return slices.Contains(c.tries, newest)
	}
	return slices.ContainsFunc(tries, func(m []string) bool {
		n, _ := strconv.Atoi(m[1])
		return slices.Contains(c.tries, n)
	})
}

// callIn is where the line has the call of the charge, nil when it has not.
func (st *planStory) callIn(line string, c *charged) []int {
	of := regexp.MustCompile(fmt.Sprintf(`g%[1]d/card#0|generation %[1]d\b`, c.generation))
	if st.generationsOf(c.run) > 1 && !of.MatchString(line) {
		return nil
	}
	return regexp.MustCompile(`(^|[^\w-])card#0($|\W)`).FindStringIndex(line)
}

// saysNoKey reports whether the line says of a call without a key that it happens again.
// It speaks for every attempt that made the call, but one that says nobody knows does not
// tell of a charge that is known done.
func (st *planStory) saysNoKey(line string, c *charged) bool {
	return !st.keyed && st.callIn(line, c) != nil && strings.Contains(line, " no key") && (!c.answered || strings.Contains(line, "is done"))
}

// newestOf is the newest attempt that came to the generation.
func newestOf(v journal.View, generation int) (n int) {
	for _, s := range append(slices.Clone(v.Past), journal.Stretch{Generation: v.Generation, Attempt: v.Attempt}) {
		if s.Generation == generation {
			n = max(n, s.Attempt)
		}
	}
	return n
}

func (st *planStory) generationsOf(run journal.RunID) int {
	v, err := st.view(run)
	if err != nil {
		return 1
	}
	n := v.Generation
	for _, s := range v.Past {
		n = max(n, s.Generation)
	}
	return n
}

// path are the calls and items that lead from one run down to another.
func (st *planStory) path(from, to journal.RunID) (out []string) {
	for to != from {
		v, err := st.view(to)
		if err != nil || v.Parent == nil {
			return nil
		}
		l := st.linkOf(v)
		step := []string{l.Record}
		if strings.HasPrefix(l.Record, "parts#") {
			step = append(step, journal.ItemName(l.Identity))
		}
		out, to = append(step, out...), v.Parent.Run
	}
	return out
}

// isPathOf reports whether "child parts#0/3da2#0" is the way from the order to the run.
func (st *planStory) isPathOf(at string, run journal.RunID) bool {
	at, ok := strings.CutPrefix(at, "child ")
	return ok && slices.EqualFunc(strings.Split(at, "/"), st.path("o", run), isShort)
}

// isShort reports whether a name in a line, whose hash may be cut, is this one.
func isShort(name, whole string) bool {
	hash, n, _ := strings.Cut(name, "#")
	h, k, _ := strings.Cut(whole, "#")
	return n == k && (hash == h || len(hash) >= 4 && len(h) == 16 && strings.HasPrefix(h, hash))
}

// hasItems reports whether the line has each item on the way from one run to another.
func (st *planStory) hasItems(line string, from, to journal.RunID) bool {
	for _, step := range st.path(from, to) {
		if len(step) > 16 && !strings.Contains(line, "/"+step[:4]) {
			return false
		}
	}
	return true
}

// linkOf is the link of its parent to the child.
func (st *planStory) linkOf(v journal.View) journal.ChildLink {
	parent, err := st.view(v.Parent.Run)
	if err != nil {
		return journal.ChildLink{}
	}
	for _, s := range append(slices.Clone(parent.Past), journal.Stretch{Children: parent.Children}) {
		for _, l := range s.Children {
			if l.Run == v.Run {
				return l
			}
		}
	}
	return journal.ChildLink{}
}

// mayMove reports whether the line says that a call on the way to the charge, inside a
// child, may be made with another input beside what stands.
func (st *planStory) mayMove(line string, run journal.RunID) bool {
	if !strings.Contains(line, "may answer otherwise") {
		return false
	}
	for run != "o" {
		v, err := st.view(run)
		if err != nil || v.Parent == nil {
			return false
		}
		at, named, _ := strings.Cut(line, ": a call before ")
		calls := strings.FieldsFunc(named, func(r rune) bool { return r == ' ' || r == ',' })
		if v.Parent.Run != "o" && st.isPathOf(at, v.Parent.Run) && slices.Contains(calls, st.linkOf(v).Record) {
			return true
		}
		run = v.Parent.Run
	}
	return false
}

// above are the runs from this one up to the order: those that no call starts again as
// things are, and the ones that a call does.
func (st *planStory) above(run journal.RunID) (behind, again []journal.RunID) {
	for run != "o" {
		v, err := st.view(run)
		if err != nil || v.Parent == nil {
			return append(behind, run), again
		}
		parent, err := st.view(v.Parent.Run)
		if err != nil {
			return append(behind, run), again
		}
		if st.isCurrent(parent, v) {
			again = append(again, run)
		} else {
			behind = append(behind, run)
		}
		run = v.Parent.Run
	}
	return behind, again
}

// isCurrent reports whether the parent's newest attempt that came to the call started
// this very child, and would do so again.
func (st *planStory) isCurrent(parent, v journal.View) bool {
	all := []journal.Stretch{{Children: parent.Children}}
	for _, s := range slices.Backward(parent.Past) {
		all = append(all, s)
	}
	for _, s := range all {
		if len(s.Children) == 0 {
			continue
		}
		return slices.ContainsFunc(s.Children, func(l journal.ChildLink) bool {
			return l.Run == v.Run && v.Key == journal.WithDecline(l.Identity, parent.Declines[l.Identity])
		})
	}
	return false
}

// Without WF_STORIES=all each table plays a few stories, picked at random and the same each
// time: under the race detector a story takes seconds. With it, in task test:plans, every
// story is played, but for two kinds of table that stay a random sample, since they have too
// many: two resets of a charge in an item, or below a child or an item of the order, and two
// generations of a charge in an item of a child or in its child.
const (
	someStories = 10
	manyStories = 3000
)

// shareOf reads WF_PART, as in 2/7: the second of seven shares, which looks at the stories
// 1, 8, 15 and so on of each table. Without it one share looks at all.
func shareOf(part string) (first, of int, err error) {
	if part == "" {
		return 0, 1, nil
	}
	a, b, _ := strings.Cut(part, "/")
	first, ferr := strconv.Atoi(a)
	of, oerr := strconv.Atoi(b)
	if ferr != nil || oerr != nil || first < 1 || first > of {
		return 0, 0, fmt.Errorf("WF_PART is %q, not a share like 2/7", part)
	}
	return first - 1, of, nil
}

// Every share plays every story, which is quick and finds the next one, and plans only the
// resets of its own. So the shares 1/n to n/n look at each story once, together at all.
func TestSharesLookAtEachStoryOnce(t *testing.T) {
	for _, of := range []int{1, 2, 7} {
		seen := map[int]int{}
		for i := range of {
			first, n, err := shareOf(fmt.Sprintf("%d/%d", i+1, of))
			if err != nil {
				t.Fatal(err)
			}
			for story := range 100 {
				if story%n == first {
					seen[story]++
				}
			}
		}
		for story := range 100 {
			if seen[story] != 1 {
				t.Errorf("%d shares look at story %d %d times", of, story, seen[story])
			}
		}
	}
	for _, bad := range []string{"0/7", "8/7", "7", "a/7", "1/b", "/"} {
		if _, _, err := shareOf(bad); err == nil {
			t.Errorf("WF_PART=%s is taken for a share", bad)
		}
	}
}

// Whoever charged and whatever came after it: the plan of a reset names each charge that
// stands and that the reset makes a second time, or puts another beside.
func TestAPlanNamesEachChargeThatIsMadeAgain(t *testing.T) {
	first, shares, err := shareOf(os.Getenv("WF_PART"))
	if err != nil {
		t.Fatal(err)
	}
	for _, place := range []placeOfPay{inOrder, inChild, inItem, inGrand, inGrandItem, inItemsKid} {
		for _, c := range []struct {
			keyed        bool
			gens, resets int
		}{{true, 1, 2}, {false, 1, 2}, {true, 2, 1}, {true, 1, 1}} {
			if place == inOrder && c.gens > 1 {
				continue
			}
			t.Run(fmt.Sprintf("%s/keyed=%v/generations=%d/resets=%d", place, c.keyed, c.gens, c.resets), func(t *testing.T) {
				t.Parallel()
				var some *rand.Rand
				all, most := os.Getenv("WF_STORIES") == "all", someStories
				deep := place == inGrand || place == inGrandItem || place == inItemsKid
				tooMany := (deep || place == inItem) && c.resets > 1 || (place == inGrandItem || place == inItemsKid) && c.gens > 1
				if all {
					most = manyStories
				}
				if !all || tooMany {
					some = rand.New(rand.NewSource(1))
				}
				played, looked, wrong, count := 0, 0, map[string]int{}, map[string]int{}
				shortest := map[string]string{}
				for want := []int{}; want != nil && (some == nil || played < most); played++ {
					st := &planStory{want: want, any: some, place: place, keyed: c.keyed, gens: c.gens, small: c.resets > 1,
						table: &runTable{runs: map[journal.RunID][]byte{}}, size: map[string]int{}, starts: map[string]int{}}
					if st.play(c.resets); st.alone {
						count["child reset alone"]++
					}
					w := ""
					if played%shares == first {
						looked++
						w = st.untold(count)
					}
					if w != "" {
						what, _, _ := strings.Cut(w, "\n")
						if text := w + "\n    " + strings.Join(st.log, "\n    "); wrong[what] == 0 || len(text) < len(shortest[what]) {
							shortest[what] = text
						}
						wrong[what]++
					}
					if want = st.next(); some != nil {
						want = []int{}
					}
				}
				t.Logf("share %d of %d looked at %d of %d stories: %v", first+1, shares, looked, played, count)
				if all && count["child reset alone"] == 0 && deep && place != inItemsKid {
					t.Error("no child was reset by itself: the table has no replaced call inside a child")
				}
				if count["made again"] == 0 {
					t.Error("no reset made a charge again: the table looks at nothing")
				}
				for _, w := range slices.Sorted(maps.Keys(wrong)) {
					t.Errorf("%d stories: %s", wrong[w], shortest[w])
				}
			})
		}
	}
}
