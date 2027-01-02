package lives

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/internal/overtime"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// WordGroup is one group of the lives that hold every word that the library says to a bank
// that knows the truth: that an error is permanent, what may still stand, what Standings
// yields, what undo names and what the plan of a reset notes. The bodies are random too:
// plain jobs that do several things, actions with and without a key, actions that pass on
// the no of another run, and children that leave something. An operator resets the run,
// prunes its history and undoes it in between. Each group makes stories of its kinds
// alone, so that a fault of one kind does not hide one of another.
type WordGroup struct {
	Name      string
	Stories   []string // what some of its lives must have come to, besides WordStories
	OnSQL     []string // the same of the few lives that are played over a database
	kinds     []string
	jobs      bool // plain jobs too
	late      bool // children end late, and the bank forgets
	drops     bool // most steps are given back, and many a refund that was made gets no answer
	prunes    bool // children have generations, and the first failure is followed by a prune
	strict    bool // the bank answers all, and refuses many refunds: each maybe needs its reason there
	parks     bool // children wait, and go on when their call may be over
	items     bool // the first seeds name what two items of a Spawn come to, and how it is started again
	undos     bool // the order is undone more often, by processes that die or are slow
	above     bool // the order gives a child back whose own refund failed
	undone    bool // undo gives the charge back before the second attempt has another action
	pairs     bool // the seed names what the first two attempts of one call have behind it, and what they hear
	newKeys   bool // with pairs: the second attempt has a new key
	keyUse    bool // the seed names which tries of one call read their key
	acts      bool // the seed names what an operator does after the first failure
	priced    bool // the seed names the input of the first three attempts of one call, and what they hear
	kidPrices bool // the seed names the price that each attempt gives to a child, and how that one ends
	lateBy    bool // the seed names a child whose Call comes too late in the second attempt
	hard      bool // the seed names how the tries of the first two attempts of one call end
	tries     bool // the seed names what three tries of one call come to
	jobs3     bool // the seed names how three tries of a plain job go
	lays      bool // the seed names which calls of one id the first two attempts make
	flies     bool // the seed names how a release changes a charge at work
	whoBack   bool // the seed names who gives one charge back in the first two attempts
	isBack    bool // the seed names what the refund of one charge gives back in them
	mixes     bool // the seed names a reset with all its options, over two charges and a wait
	backs2    bool // the seed names a refund that failed and is started again
	codes     bool // the seed names what the codec cannot do in them
	kidLinks  bool // the refund of links is a child
	links     bool // the seed names a refund that is sent without its link, and later with it
	joins     bool // the seed names how the errors of two calls are joined
	alone     bool // detached children that failed are started again alone
	reuses    bool // the order is undone and deleted, and another one begins under its id
	mixed     bool // any order meets the events that other groups make orders for
	plain     bool // half of the refunds have no key
	dones     bool // the seed names what the runs below a child come to that ends done and is given back
	moves     bool // the seed names a payment that the second attempt never sends, at another place than before
}

// WordGroups are all of them.
var WordGroups = []WordGroup{
	{Name: "plain jobs of several things", kinds: []string{stepKeyed, stepChild}, jobs: true},
	{Name: "actions without a key", kinds: []string{stepUnkeyed, stepRun, stepKeyed}},
	{Name: "actions that pass on a no", kinds: []string{stepPasses, stepKeyed}},
	{Name: "children that leave something", kinds: []string{stepKeyed, stepChild, stepChild}},
	{Name: "calls whose time is over", kinds: []string{stepLate, stepKeyed}},
	{Name: "children of actions without a key", kinds: []string{stepUnkeyed, stepRun, stepChild}},
	{Name: "everything beside everything", kinds: []string{stepKeyed, stepUnkeyed, stepRun, stepPasses, stepChild, stepLate}, jobs: true},
	{Name: "refunds that are refused", kinds: []string{stepKeyed, stepChild}, strict: true},
	{Name: "children that end late", kinds: []string{stepKeyed, stepWaits, stepChild}, late: true},
	{Name: "a release that changes a promise", kinds: []string{stepChanged, stepKeyed}},
	{Name: "children that stop after a refund", kinds: []string{stepOvertime, stepKeyed}},
	{Name: "an action that is replaced or renamed", kinds: []string{stepReplaced, stepRenamed, stepKeyed}, drops: true},
	{Name: "attempts that each draw their action", kinds: []string{stepDrawn, stepDrawn, stepKeyed}, drops: true},
	{Name: "each attempt beside the one before", kinds: []string{stepDrawn}, pairs: true, Stories: []string{backAsTold}},
	{Name: "each attempt beside the one before, under a new key", kinds: []string{stepDrawn}, pairs: true, newKeys: true,
		Stories: []string{pairedNewKey, backAsTold}},
	{Name: "tries that do not read their key", kinds: []string{stepKeyUse}, keyUse: true},
	{Name: "an operator between two attempts", kinds: []string{stepKeyed}, acts: true},
	{Name: "each attempt with an input of its own", kinds: []string{stepPriced}, priced: true, Stories: []string{"a call with another input"}},
	{Name: "answers that cannot be kept or come too late", kinds: []string{stepScripted}, hard: true, Stories: scriptStories},
	{Name: "children that are called too late", kinds: []string{stepLateCall}, lateBy: true, Stories: []string{
		"a child was called too late", "a new key for a call that came too late",
	}},
	{Name: "payments in another order, one of them never sent", kinds: []string{stepKeyed}, moves: true, Stories: movedStories},
	{Name: "three tries of one call", kinds: []string{stepTries}, tries: true, Stories: []string{"a third try"}},
	{Name: "a plain job that is tried again", kinds: []string{stepKeyed}, jobs3: true, Stories: []string{"a try of a job"}},
	{Name: "children that are cancelled after they paid", kinds: []string{stepCancelled, stepCancelled, stepKeyed}, Stories: []string{
		"a child that paid was cancelled", "a child that paid went on to its end",
	}},
	{Name: "calls that a release adds, removes or moves", kinds: []string{stepLaid}, lays: true, Stories: []string{
		"a release changed which calls there are", "a second call under one id",
	}},
	{Name: "a release while a charge is at work", kinds: []string{stepInFlight}, flies: true, Stories: []string{
		"a release came while a charge was at work", "a run or a generation of the new version",
	}},
	{Name: "who gives a charge back", kinds: []string{stepRefunds}, whoBack: true, Stories: append(storiesOf(allWhoGiveBack),
		"a reset of a refund by itself was refused")},
	{Name: "what a refund gives back", kinds: []string{stepRefunds}, isBack: true, Stories: storiesOf(allGivenBack)},
	{Name: "a reset with all its options", kinds: []string{stepKeyed}, mixes: true, Stories: optionStories},
	{Name: "a refund that is started again", kinds: []string{stepKeyed}, backs2: true, Stories: againStories},
	{Name: "a child that is called with another price", kinds: []string{stepKeyed}, kidPrices: true, Stories: childPriceStories},
	{Name: "a codec that fails or changes its keys", kinds: []string{stepKeyed}, codes: true, Stories: codecStories},
	{Name: "errors that are joined or have a code of the host", kinds: []string{stepJoined}, joins: true, Stories: joinStories},
	{Name: "a refund that has its link in some tries", kinds: []string{stepKeyed}, links: true, Stories: []string{
		linkedNow, linkForgotten, linkRefuses, refusedOnceBack, agree.AskedBeside,
	}},
	{Name: "a refund by a child that has its link in some tries", kinds: []string{stepKeyed}, links: true, kidLinks: true, Stories: []string{
		linkedNow, linkForgotten, linkRefuses, linkOnCall,
	}},
	{Name: "a release while a refund is at work", kinds: []string{stepReleased, stepKeyed}},
	{Name: "children that go on after their call", kinds: []string{stepParked, stepParked, stepKeyed}, parks: true},
	{Name: "a Spawn whose items pay", kinds: []string{stepSpawn, stepSpawn, stepKeyed}, items: true,
		Stories: []string{spawnOfNone, spawnOfOne, otherList}},
	{Name: "an undo that is cut off or taken over", kinds: []string{stepKeyed, stepKeyed, stepUnkeyed, stepChild}, undos: true},
	{Name: "a child that is given back after it ran again", kinds: []string{stepKeyed}, above: true, Stories: []string{startedBelow}},
	{Name: "another action after an undo", kinds: []string{stepDrawn}, undone: true, Stories: []string{undoneFirst}},
	{Name: "refunds without a key", kinds: []string{stepKeyed, stepUnkeyed, stepChild}, plain: true, drops: true, Stories: []string{
		"a refund by a " + backByPlain, "a refund by a " + backByFunc,
	}},
	{Name: "orders that meet every event", kinds: []string{stepKeyed, stepPriced, stepUnkeyed, stepRun, stepChild, stepCancelled}, mixed: true, Stories: mixedStories},
	{Name: "every kind of call meets every event", kinds: everyCall, mixed: true, drops: true, Stories: mixedStories},
	{Name: "children of every kind meet every event", kinds: append([]string{stepChild, stepChild, stepChild, stepChild}, everyCall...), mixed: true, late: true,
		Stories: mixedStories},
	{Name: "every event, and an undo that is cut off or taken over", kinds: everyCall, mixed: true, undos: true, Stories: mixedStories},
	{Name: "a prune between a refund and the undo", kinds: []string{stepKeyed, stepChild, stepChild}, prunes: true,
		Stories: []string{byPerson, deletedByPerson, chargedAgain, leftToUndo, namedByPerson}},
	{Name: "a detached child that is started again alone", kinds: []string{stepLoose, stepLoose, stepLooseBack, stepLooseBack, stepChild, stepKeyed}, alone: true,
		Stories: aloneStories},
	{Name: "a child that ended done is given back over what its runs left", kinds: []string{stepKeyed}, dones: true, Stories: belowStories},
	{Name: "an id that another order had", kinds: []string{stepKeyed, stepUnkeyed, stepRun, stepChild}, reuses: true,
		Stories: []string{idAgain, undoneIDAgain, oldChildAlone, oldParentGave}, OnSQL: []string{idAgain, oldChildAlone}},
}

// WordStories are what some life of a thousand of each group must have come to.
var WordStories = []string{
	"reset", "a pruned generation", "undone in between", "a new generation", allClear, "something stands", "undone at the end",
	agree.AskedUndo, agree.AskedReset, agree.AskedError, agree.AskedPruned,
	otherClock,
}

const allClear = "all is clear and nothing stands"

// Needs are the stories that some life of a thousand of the group must have come to. deaths
// says that processes die. A release that changes a charge at work then always ends the
// process that made it, and the bank holds nothing for clear after a process that died: none
// of those lives can come to allClear. Nor can one with a refund that the library took
// for work, or one whose charge was given back and then sent again.
func (g WordGroup) Needs(deaths bool) []string {
	all := slices.Concat(WordStories, g.Stories)
	if deaths && g.undos {
		all = append(all, undoCancelled, againBeside, askedWithoutAction)
	}
	if deaths && g.flies || g.links || g.above || g.undone {
		all = slices.DeleteFunc(all, func(story string) bool { return story == allClear })
	}
	return all
}

// Clock is the real clock, which a life may move ahead.
type Clock = overtime.Clock

// WordStore is what these lives need of a store.
type WordStore struct {
	journal.InlineStore
	// Prune forgets all that ended before the time. The store holds no other run that is still
	// needed. It deletes n runs at most: one that is cut off has deleted an order and not its
	// children.
	Prune func(before time.Time, n int) error
	// Forget is called when the process that ran the order died, and its holds with it.
	// nil: no process dies.
	Forget func()
	// Cancel asks a run to stop, as an operator does. nil: nobody cancels an undo run whose
	// process died.
	Cancel func(run workflow.RunID) error
	// Clock is the one that the store reads, nil when it reads the real one. No time may pass
	// there: the group whose children go on later needs it.
	Clock *Clock
	// Move pins a run that has not ended to another version of its flow. nil: the store has
	// no such call.
	Move func(run workflow.RunID, version int) error
	// Page is another one that tells a person of a run, and holds itself to the history.
	// nil: nobody does.
	Page func(run workflow.RunID) (agree.Report, error)
}

// page is what Page says, nothing when there is none.
func (s WordStore) page(run workflow.RunID) (agree.Report, error) {
	if s.Page == nil {
		return agree.Report{}, nil
	}
	return s.Page(run)
}

// wordLife is one life of a random order.
type wordLife struct {
	*wordBank
	testing.TB
	st           WordStore
	id           workflow.RunID
	deaths       *rand.Rand // of the processes; another one, so that a life without them goes the same way
	top          *wordBody
	changed      string                                           // what an operator did last, "" for nothing
	saidNo       map[string]bool                                  // the runs whose last pass ended with a no of its own, by path
	carried      map[string]string                                // what the generations before did, as the body carries it on, by path
	over         *overtime.Store                                  // the store of a pass, which keeps back the end of a slow child
	slow         map[string]time.Duration                         // the paths whose child is slow in this attempt, and the time of the call
	prunes       bool                                             // the first failure is followed by a prune, and children wait in their later generations
	released     map[string]bool                                  // the paths whose action runs the new release
	whole        *wholeStore                                      // what the history would be had nothing been pruned
	items        itemScript                                       // what the seed names of a Spawn
	isScripted   bool                                             // the seed names what the first attempts come to
	late         *lateFacts                                       // when the children of the first attempt go on, when the seed names it
	began        string                                           // the path of the body that began last
	atWork       *flight                                          // the refund that was asked for last
	undoReset    bool                                             // an operator started an undo run again
	parks        bool                                             // each parked child goes on when chance has it
	leftBehind   map[workflow.RunID]bool                          // the children that a new key replaced
	waiting      map[workflow.RunID]workflow.Flow[string, string] // the flows of the children that waited
	flights      map[string]*flight                               // the refunds that a release may change while they are at work
	process      *dyingStore                                      // the store of the process that runs the order, nil when it cannot die
	isHeld       bool                                             // an operator died in a reset, and may hold the run still
	unkeyed      map[string]int                                   // of each attempt that sent a refund without a key: the processes that had died
	draws        map[string]drawn                                 // what each attempt has behind a call
	behind       map[int]drawn                                    // by attempt: what it has, when the seed names it
	backIn       map[string]int                                   // the attempt that first gave the path back
	keyUse       *keyUse                                          // which tries read their key, nil in other groups
	lateCall     *lateCall                                        // which attempts call too late, nil in other groups
	linked       []*charge                                        // what the flow gave back by a link to a call that says nothing of it
	moved        *moved                                           // the payment that is never sent, nil in other groups
	newKeyNext   bool                                             // the next reset asks for a new key of the first call
	operated     *operated                                        // what an operator does, nil in other groups
	named        int                                              // with isScripted: how many attempts that is, when it is more than two
	prices       *prices                                          // of a group whose calls have a price
	scripts      *scripts                                         // of a group whose tries end as a script says
	tries        *callTries                                       // of a group whose call has three tries
	jobTries     *jobTries                                        // of a group whose job is tried again
	layout       *layouts                                         // which calls a step makes, nil in other groups
	charging     *chargeInFlight                                  // the charge that a release changes, nil in other groups
	refunders    *refunders                                       // how each attempt gives back, nil in other groups
	mixed        *mixed                                           // what comes to any order, nil in other groups
	options      *resetOptions                                    // the reset with all its options, nil in other groups
	again        *refundAgain                                     // the refund that is started again, nil in other groups
	childPrice   *childPrice                                      // of a group whose child has a price, nil in other groups
	noOf         map[string]bool                                  // the runs whose last pass ended with a permanent error, by path
	callsBack    map[string]bool                                  // the calls of a child that their caller gave back, by path
	isBlurred    bool                                             // money went back in a way that the library cannot know
	tookNewKey   bool                                             // an operator gave a call a new key
	codecs       *codecs                                          // the codec of the store, nil in other groups
	isBetween    bool                                             // the undo of now is not the last thing that happens
	undoneIn     int                                              // the attempt of the order that an undo gave something back of, 0 for none
	refunding    string                                           // the path that the flow gives back now
	linkLater    *linkLater                                       // the refund whose link comes later, nil in other groups
	joined       *joined                                          // how errors are joined, nil in other groups
	tidies       *rand.Rand                                       // of who cancels undo runs; another one, so that the rest of a life stays as it was
	reuses       bool                                             // the order ends for good, and is deleted alone
	endedBy      time.Time                                        // with reuses: a time when the order had ended and its undo had not begun, or both had
	onlyHeard    *rand.Rand                                       // which bodies tell only of what they heard
	askChild     *rand.Rand                                       // which run below the order is asked about by itself
	hosts        *rand.Rand                                       // the clock of each host
	isAsked      map[journal.RunID]bool                           // the undo runs that somebody cancelled after their work, and that have not ended
	lostNo       bool                                             // a worker without its lease may have heard a no of the bank to an undo
	undone       map[agree.TryID]bool                             // the calls that an undo gave back
	ends         agree.Ends                                       // what the order had saved when it failed
	careful      map[string]bool                                  // the names that undo asked about last, where it need not be sure
	below        *runsBelow                                       // the runs of a child that ends done, nil in other groups
	above        *backAbove                                       // the child that the order gives back later, nil in other groups
	contradicts  map[string]string                                // where two readers contradict one another, by the kind
	fault        string                                           // the first untrue word
	how          string
	asked        int // how often the history was held
	count        map[string]int
	alone        bool                      // detached children that failed are started again alone
	loose        map[workflow.RunID]*loose // those children
	hasWaited    bool                      // the order waited once for its signal, and such a child could go on meanwhile
	isLeftToWait bool                      // it waits for that now
}

// spread is the order of a table of so many that the seed names. It takes them in steps of a
// prime that divides none of the tables: neighbours differ in all that a table names, so that
// a short run has some of each, and as many seeds as there are orders still make each once.
func spread(seed, orders int64) int64 {
	const step = 149
	return seed%orders*step%orders + seed/orders*orders
}

// Words is the life of the group that seed names of the order run. The store must not know
// run yet.
func (g WordGroup) Words(t testing.TB, st WordStore, run workflow.RunID, seed int64) Life {
	m := g.life(t, st, run, seed)
	if m.live(); g.reuses && m.fault == "" {
		m = m.useIDAgain(g, seed)
	}
	return Life{Log: m.log, Count: m.count, Faults: m.faults()}
}

// life is that life before anything happened.
func (g WordGroup) life(t testing.TB, st WordStore, run workflow.RunID, seed int64) *wordLife {
	r := rand.New(rand.NewSource(seed))
	w := &wordWriter{r: r, kinds: g.kinds, jobs: g.jobs, strict: g.strict, late: g.late || g.prunes || g.alone, backs: g.prunes || g.drops}
	m := &wordLife{
		wordBank: &wordBank{
			r: r, strict: g.strict, forgets: g.late, mute: g.prunes, drops: g.drops, refunds: map[string]bool{}, undos: g.undos, refused: map[string]bool{},
			doubts: map[string]doubt{}, waiting: map[string][]doubt{}, ever: map[string]string{}, replies: map[string]int{},
			lost: map[string]bool{}, owed: map[string][]*charge{}, open: map[string]bool{}, saidYes: map[string]bool{},
		},
		TB:         t,
		st:         st,
		id:         run,
		deaths:     rand.New(rand.NewSource(seed)),
		tidies:     rand.New(rand.NewSource(seed + 1)),
		hosts:      rand.New(rand.NewSource(seed + 2)),
		askChild:   rand.New(rand.NewSource(seed + 7)),
		onlyHeard:  rand.New(rand.NewSource(seed + 6)),
		top:        w.body(0, 1+r.Intn(2)),
		saidNo:     map[string]bool{},
		noOf:       map[string]bool{},
		callsBack:  map[string]bool{},
		carried:    map[string]string{},
		released:   map[string]bool{},
		over:       overtime.NewOn(st, cmp.Or(st.Clock, &Clock{})),
		slow:       map[string]time.Duration{},
		prunes:     g.prunes,
		reuses:     g.reuses,
		alone:      g.alone,
		loose:      map[workflow.RunID]*loose{},
		backIn:     map[string]int{},
		draws:      map[string]drawn{},
		parks:      g.parks,
		waiting:    map[workflow.RunID]workflow.Flow[string, string]{},
		leftBehind: map[workflow.RunID]bool{},
		flights:    map[string]*flight{},
		unkeyed:    map[string]int{},
		whole:      newWholeStore(st),
		count:      map[string]int{},
		undone:     map[agree.TryID]bool{},
		careful:    map[string]bool{},
		ends:       agree.Ends{},
		isAsked:    map[journal.RunID]bool{}, contradicts: map[string]string{},
	}
	switch {
	case g.pairs:
		m.pair(seed)
		m.newKeyNext = g.newKeys
	case g.parks && seed < lateScripts:
		m.lateScript(seed)
	case g.items && seed%4 != 3 && seed-seed/4 < spawnScripts: // each fourth has lists of any length
		m.spawnScript(seed - seed/4)
	case g.keyUse:
		m.useKey(seed)
	case g.acts:
		m.operate(seed)
	case g.lateBy:
		m.callTooLate(seed)
	case g.priced:
		m.pricedAttempts(seed)
	case g.hard:
		m.scriptedAttempts(seed)
	case g.tries:
		m.tryThrice(seed)
	case g.jobs3:
		m.tryJob(seed)
	case g.lays:
		m.layCalls(seed)
	case g.flies:
		m.changeInFlight(seed)
	case g.whoBack:
		m.refundBy(seed)
	case g.isBack:
		m.refundOf(seed)
	case g.mixes:
		m.resetWithOptions(seed)
	case g.kidPrices:
		m.pricedChildren(seed)
	case g.backs2:
		m.refundTwoTimes(seed)
	case g.codes:
		m.codecTroubles(seed)
	case g.links:
		m.linkRefundLater(seed, g.kidLinks)
	case g.above:
		m.giveBackAbove(seed)
	case g.dones:
		m.giveDoneBack(seed)
	case g.undone:
		m.undoAndAsk(seed)
	case g.joins:
		m.joinErrors(seed)
	case g.mixed:
		m.mix(seed)
	case g.plain:
		m.takeKeys(m.top, rand.New(rand.NewSource(seed+4)))
	case g.moves:
		m.moveUnsent(seed)
	case g.prunes && seed%2 == 1:
		m.chargeAgain()
	}
	m.top.name = "order"
	m.say("seed %d: %v", seed, m.top)
	return m
}

// lie keeps the first untrue word.
func (m *wordLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

func (m *wordLife) view() journal.View {
	v, err := m.st.View(bg, m.id)
	if err != nil {
		m.Fatal(err, m.log)
	}
	return v
}

// play is one attempt of the order.
func (m *wordLife) play(more ...workflow.InlineOption) error {
	var err error
	before := m.attempts()
	for {
		var st journal.InlineStore = m.over
		if m.st.Forget != nil && m.deaths.Intn(3) == 0 {
			st = &dyingStore{InlineStore: m.over, left: 1 + m.deaths.Intn(12)}
		}
		if m.st.Forget != nil && (m.charging != nil || m.top.isReleased()) { // a release stops the old process
			if _, dies := st.(*dyingStore); !dies {
				st = &dyingStore{InlineStore: m.over, left: math.MaxInt}
			}
		}
		m.process, _ = st.(*dyingStore)
		m.last, m.began, m.refunding = "", "", ""
		opts := []workflow.InlineOption{
			workflow.Store(m.coded(st)), workflow.Clock(m.host()), workflow.RunIDOf(m.id), workflow.Answers(m.ready), workflow.WithErrors(m.joined.codes()),
		}
		over := m.codecs.playing()
		_, err = workflow.RunInline(bg, m.flow(m.top, ""), "", append(more, opts...)...)
		over()
		m.ends.See(m.peek())
		if errors.Is(err, workflow.ErrWaiting) && (m.goesOnAlone() || m.below.passes(m) || m.passTime()) {
			more = nil
			continue
		}
		if errors.Is(err, workflow.ErrChanged) && m.takeBack() {
			more = nil
			continue
		}
		if m.waitForHold(err) {
			continue
		}
		if m.codecs != nil && m.process.isDead() && !errors.Is(err, errDied) { // it died as it gave the order back
			err = errors.Join(err, errDied)
		}
		if m.codecs.comesBack(err) || m.codecs.isMended(err) {
			if m.attempts() > before { // the reset was saved
				more = nil
			}
			continue
		}
		if m.began != "" { // the reset was saved
			m.isHeld = false
		} else if errors.Is(err, errDied) && len(more) > 0 {
			m.isHeld = true
		}
		if !errors.Is(err, errDied) {
			break
		}
		m.say("the process dies: %v", err)
		m.count["a process died"]++
		for _, c := range m.standing(m.last) { // the answer may have died with it
			c.told = false
		}
		if m.began != m.last { // so may the body that began last
			m.doubt(m.began, "a process that died")
		}
		m.doubt(m.last, "a process that died") // nobody asked: a body may have done something all the same
		m.st.Forget()
		m.stop()   // a slow child, on another worker, outlives it
		more = nil // a reset is saved before its attempt begins, or not at all
	}
	m.say("the order ends: %v", err)
	m.dropHeld()
	m.stop()
	m.landLate()
	if m.askedBack != "" {
		m.lie("a charge goes out again under the key of one that undo gave back", "%s", m.askedBack)
	}
	for i, c := range m.charges {
		if c.back > 1 {
			m.lie("the order gave a "+c.what+" back twice", "charge %d of %s", i, c.path)
		}
	}
	return err
}

// peek is the order as the store has it, the zero View before it began.
func (m *wordLife) peek() journal.View {
	v, _ := m.st.View(bg, m.id)
	return v
}

// attempts are those of the order so far, 0 before it began.
func (m *wordLife) attempts() int {
	return m.peek().Attempt
}

// ready answers the wait of a later generation, when the ones before may have been pruned.
func (m *wordLife) ready(_ context.Context, w workflow.Waiting) ([]byte, error) {
	if w.Signal == isOver.Name() {
		return nil, workflow.ErrWaiting
	}
	if w.Signal == isPrice.Name() {
		return m.options.says(), nil
	}
	if m.below.pauses(w) {
		return nil, workflow.ErrWaiting
	}
	if m.alone && !m.hasWaited { // the order stops as one that waits
		m.hasWaited, m.isLeftToWait = true, true
		return nil, workflow.ErrWaiting
	}
	m.hasWaited = false
	if m.r.Intn(2) == 0 {
		m.prune()
		if m.prunes || m.below != nil { // a pruned generation may be spoken of with more care than its history would need
			m.doubt("", "a pruned generation")
		}
	}
	if m.deaths.Intn(2) == 0 {
		m.endStragglers()
	}
	return []byte(`"yes"`), nil
}

func (m *wordLife) live() {
	m.holdError(m.play())
	m.holdHistory()
	if m.prunes && m.fault == "" && m.view().Status == journal.RunFailed {
		m.pruneHeld()
		m.holdHistory()
	}
	for range 4 {
		if m.late != nil && m.late.isUndoneNext {
			break
		}
		if m.fault != "" || m.view().Status != journal.RunFailed {
			break
		}
		x := m.r.Intn(10)
		if m.isScripted && m.view().Attempt < max(m.named, 2) {
			x = 0
		}
		switch {
		case m.operates(), m.mixed.changesBody(m):
		case x < 6 && (!m.undos || x < 3):
			m.reset()
		case x < 8:
			m.pruneHeld()
		case x < 9 || m.undos:
			m.undoInBetween()
			if m.parks || m.deaths.Intn(3) == 0 {
				m.resetUndo()
			}
		}
		if m.deaths.Intn(2) == 0 {
			m.endStragglers()
		}
		m.startAlone()
		m.holdHistory()
	}
	if m.fault == "" {
		for n := 0; len(m.stragglers()) > 0; n++ {
			if n == 1000 { // each goes on in every other round, or is next
				m.Fatal(m.noEnd())
			}
			m.endStragglers()
		}
		m.cancelAndStartAlone()
		m.settle()
	}
}

// waitForHold lets the hold of an operator end whose process died before its reset was saved:
// until then the store refuses the next one. It reports whether that was the error.
func (m *wordLife) waitForHold(err error) bool {
	if !m.isHeld || !errors.Is(err, journal.ErrLeaseLost) {
		return false
	}
	m.isHeld = false
	m.over.Pass(journal.OperatorLease)
	m.say("the hold of an operator who died is over")
	return true
}

// takeOrder takes the order for an operator.
func (m *wordLife) takeOrder() (journal.Begun, error) {
	req := journal.BeginRequest{Run: m.id, Operator: true, Now: m.host().Now()}
	begun, err := m.st.Begin(bg, req)
	if m.waitForHold(err) {
		req.Now = m.host().Now()
		return m.st.Begin(bg, req)
	}
	return begun, err
}

// ownList is what a run says itself of what it left, in its error: the last list there is, for one
// before it is that of a run below. It is "" when there is none, or when the run says that nothing
// is left.
func ownList(text string) string {
	i := strings.LastIndex(text, "may still stand: ")
	if i < 0 || strings.Contains(text[i:], "; nothing of that is left") {
		return ""
	}
	return text[i:]
}

// holdError holds what the order says of itself when it fails.
func (m *wordLife) holdError(err error) {
	if err == nil {
		return
	}
	if m.began == "" && errors.Is(err, errRefused) { // the codec ended the attempt before the body began: the no is that of an older one
		delete(m.saidNo, "")
		delete(m.noOf, "")
	}
	stand, own := m.standing(""), err.Error()
	own = own[strings.LastIndex(own, "\n")+1:] // above it may stand what a child had left, and the order gave back
	left := ownList(own) != ""
	switch {
	case workflow.IsPermanent(err) && len(stand) > 0:
		m.lie("the order says that nothing is left, and a "+stand[0].what+" stands", "%v", err)
	case m.saidNo[""] && len(stand) > 0 && !left:
		m.lie("the order does not say what may still stand", "%v", err)
	case m.noOf[""] && !workflow.IsPermanent(err) && m.isAllClear("") && m.wentOnWithoutCalls():
		m.count["the order is careful about a generation that went on without a saved call"]++ // it may have acted by itself
	case m.noOf[""] && !workflow.IsPermanent(err) && m.isAllClear(""):
		m.lie("the order fails for good where all is clear, and its error is not permanent", "%v", err)
	case m.unclear || len(stand) > 0 || !m.saidNo[""]: // the error may be that of a child, whose words are of the child
	case left: // a name too many costs a look: agree holds which ones the order has to know better
		m.count["the order lists what may still stand, and nothing does"]++
	case !workflow.IsPermanent(err):
		m.lie("the order says no with nothing left, and its error is not permanent", "%v", err)
	}
}

// wentOnWithoutCalls reports whether an older generation of the order ended done and saved no call: nobody but its
// body knows that it did nothing outside one, so the error names the work of that body.
func (m *wordLife) wentOnWithoutCalls() bool {
	v, err := m.st.View(bg, m.id)
	if err != nil {
		m.Fatal(err, m.log)
	}
	return slices.ContainsFunc(v.Past, func(s journal.Stretch) bool {
		return s.Generation != v.Generation && !s.Called && s.BodyEnd == journal.BodyDone
	})
}

// actions are what undo may give back by itself.
func (m *wordLife) actions() (out []undo.Action) {
	names := []string{
		stepKeyed, stepUnkeyed, stepLate, stepChanged, stepReleased, stepParked, stepSpawn, stepKeyUse, stepTries, stepCancelled,
		stepReplaced, stepReplaced + newAction, stepRenamed, stepRenamed + newAction, stepDrawn, stepDrawn + newAction, stepDrawn + movedAction,
		stepPriced, stepScripted, stepLaid, stepInFlight, stepOption, stepJoined, stepMoved, stepLoose, stepLooseBack, stepBelow,
	}
	for _, name := range names {
		a, ok := undo.Undoable[string, string](bankUndo{name, m.wordBank})
		if !ok {
			m.Fatal("the charge has no undo")
		}
		out = append(out, a)
	}
	if m.linkLater != nil {
		return append(out, m.linkActions()...)
	}
	return append(out, m.refundActions()...)
}

// names are the names of all that undo speaks of.
func (m *wordLife) names() (names []string, err error) { return m.namesOn(m.st, m.holdQuestions) }

// namesOn are those of a store. asked is told of what undo asks a person there, nil for nobody.
func (m *wordLife) namesOn(st journal.InlineStore, asked func(*undo.NotCoveredError)) (names []string, err error) {
	st = m.coded(st)
	p, err := undo.Plan(bg, st, m.id, m.actions())
	var left *undo.NotCoveredError
	if errors.As(err, &left) { // it names first what it cannot do, and then the rest
		if asked != nil {
			asked(left)
		}
		names = left.Keys
		beside := p
		p, err = undo.Plan(bg, st, m.id, m.actions(), undo.Skip(left.Keys...))
		m.holdBeside(beside, left, p, err)
	}
	for _, n := range p.NotCovered { // beside an undo.ErrNotOpened
		names = append(names, n.Key)
	}
	for _, e := range p.Effects {
		if !e.Undone {
			names = append(names, e.Key)
		}
	}
	return append(names, p.Passed...), err
}

// holdBeside holds a plan that undo refused, and what it said of the rest: each thing in it is
// in the plan that passes over what is not covered, in the same words.
func (m *wordLife) holdBeside(beside undo.Preview, left *undo.NotCoveredError, skipped undo.Preview, err error) {
	var keys []string
	for _, n := range beside.NotCovered {
		keys = append(keys, n.Key)
	}
	if !slices.Equal(keys, left.Keys) {
		m.lie("a refused plan names other things than its error", "%v, and the error %v", keys, left.Keys)
	}
	if err != nil {
		return
	}
	for _, e := range beside.Effects {
		if !slices.Contains(skipped.Effects, e) {
			m.lie("a refused plan shows an effect that the plan does not have", "%+v, want one of %+v", e, skipped.Effects)
		}
	}
	for _, g := range beside.GivenBack {
		if !slices.Contains(skipped.GivenBack, g) {
			m.lie("a refused plan says that something was given back, and the plan does not", "%+v, want one of %+v", g, skipped.GivenBack)
		}
	}
}

// holdHistory holds what Standings and the plan of an undo say to the bank.
func (m *wordLife) holdHistory() {
	if m.fault == "" {
		m.asking(func() {
			m.holdAnswers()
			m.holdPruned()
		})
	}
}

func (m *wordLife) holdAnswers() {
	stand := m.standing("")
	if len(stand) > 0 {
		m.count["something stands"]++
	} else if !m.unclear {
		m.count[allClear]++
	}
	v := m.view()
	if v.Generation > 1 {
		m.count["a new generation"]++
	}
	if slices.ContainsFunc(v.Past, func(s journal.Stretch) bool { return s.Pruned != nil }) {
		m.count["a pruned generation"]++
	}
	var all []journal.Standing
	err := journal.Standings(m.read, m.id, func(s journal.Standing) error { all = append(all, s); return nil })
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, c := range stand {
		if !slices.ContainsFunc(all, func(s journal.Standing) bool { return s.Word != journal.UndoneDone && c.isOf(s) }) {
			m.lie("Standings does not say that a "+c.what+" stands", "charge %d of %s; it says %s", slices.Index(m.charges, c), c.path, wordsOn(all))
		}
	}
	m.holdGivenBack(all)
	m.holdMaybes(all)
	if len(m.stragglers()) > 0 { // undo waits for them
		return
	}
	clear(m.careful)
	names, err := m.names()
	if err != nil {
		if s := m.view().Status; s == journal.RunFailed || s.Ended() {
			m.lie("undo cannot plan", "%v", err)
		}
		return
	}
	for _, c := range stand {
		if !m.isNamed(c, names) {
			m.lie("undo does not name a "+c.what+" that stands", "charge %d of %s; it names %v", slices.Index(m.charges, c), c.path, names)
		}
	}
	m.holdEach(stand, all, names)
	forNothing := slices.ContainsFunc(names, func(name string) bool { return !m.careful[name] })
	if !m.unclear && len(stand) == 0 && forNothing {
		m.lie("undo names something, and nothing stands", "%v", names)
	}
	m.holdUnread(stand)
	m.holdLinked(all, names)
	m.moved.holdClear(all)
	m.holdReaders()
}

// holdMaybes looks for a "maybe" where the bank knows that nothing was unclear.
func (m *wordLife) holdMaybes(all []journal.Standing) {
	last := map[string]int{}
	for _, s := range all {
		last[s.Path+"/"+s.Record.Key] = max(s.Attempt, last[s.Path+"/"+s.Record.Key])
	}
	for _, s := range all {
		if s.Pruned || s.Live || s.Gone {
			continue
		}
		m.count["words of Standings"]++
		why := m.whyMaybe
		if s.Attempt < last[s.Path+"/"+s.Record.Key] {
			why = m.whyEver
		}
		if s.Word == journal.UndoneUnknown && m.isBackUnheard(pathOf(s.Path+"/"+s.Record.Key)) {
			m.count["Standings says maybe, after "+backOverSpawn]++
			continue
		}
		if s.Word == journal.UndoneUnknown || !s.Done && s.Word == "" {
			m.holdMaybe("Standings says maybe", pathOf(s.Path+"/"+s.Record.Key), wordsOn(all), why)
		}
	}
}

// holdQuestions does the same for what undo asks a person. A person has to look at what the
// body of a plain job did, however clear it is, and at a pruned generation or child.
func (m *wordLife) holdQuestions(left *undo.NotCoveredError) {
	reasons := agree.Reasons(left)
	for _, name := range left.Keys {
		last, why := name[strings.LastIndex(name, "/")+1:], reasons[name]
		if strings.Contains(why, "may have given it back, or not") && !strings.Contains(why, "nobody knows") && m.isBackUnheard(pathOf(name)) {
			m.count["undo asks a person, after "+backOverSpawn]++ // as Standings does
			m.careful[name] = true
			continue
		}
		if gone := strings.Contains(left.Error(), name+" (child run "); !gone && last != journal.FromBody && !agree.IsAttempt(last) {
			m.holdMaybe("undo asks a person", pathOf(name), left.Error(), m.whyMaybe)
		}
	}
}

func (m *wordLife) holdMaybe(what, path, said string, whyOf func(path string) string) {
	why := whyOf(path)
	if why == "" {
		m.lie(strings.TrimSuffix(what+" where all is clear, after "+m.changed, ", after "), "%s; it says %s", path, said)
	}
	m.count[what+", after "+why]++
}

// wordsOn are the names of the standings, each with the word on it.
func wordsOn(all []journal.Standing) string {
	var out []string
	for _, s := range all {
		out = append(out, fmt.Sprintf("%s/g%d/a%d/%s: %q %s", s.Path, s.Generation, s.Attempt, s.Record.Key, s.Word, s.By))
	}
	return strings.Join(out, ", ")
}

func (m *wordLife) read(id workflow.RunID) (journal.View, error) { return m.st.View(bg, id) }

// isOf reports whether the standing may be the charge.
func (c *charge) isOf(s journal.Standing) bool {
	if s.Pruned && s.Path == "" { // it speaks for all below it
		return true
	}
	if s.Run != c.run {
		return s.Pruned && strings.HasPrefix(c.path, pathOf(s.Path))
	}
	call := c.path[strings.LastIndex(c.path, "/")+1:]
	return s.Pruned || s.Body() || s.Record.Key == call+"#0" || s.Record.Key == call
}

// reset starts the order again from one of its calls. What is charged a second time then
// has to be in the plan.
func (m *wordLife) reset() {
	v := m.view()
	calls := namesOfCalls(v)
	req := journal.ResetRequest{From: calls[m.r.Intn(len(calls))]}
	if first := m.firstCall(); m.isScripted && v.Attempt < max(m.named, 2) && slices.Contains(calls, first) {
		req.From = first
	} else if m.r.Intn(6) == 0 && (m.keyUse == nil || !m.keyUse.byNumber) { // a new key changes nothing for an action that sends a number
		req.NextKey = []string{req.From}
	}
	asksNewKey := m.asksNewKey(v, req.From)
	if asksNewKey {
		req.NextKey = []string{req.From}
	}
	if m.isSpawn(v, req.From) {
		req = m.itemsAgain(v, req.From)
	}
	if x, ok := m.namedReset(v); ok {
		req = x
	}
	m.mixed.keeps(m, &req)
	plan, err := journal.PlanReset(v, req, m.read)
	m.say("reset from %s, keep done %v, new key %v: notes %q, unknown %q, raises %q, %v",
		req.From, req.KeepDone, req.NextKey, plan.Notes, plan.Unknown, plan.Raises, err)
	if asksNewKey {
		m.holdNewKey(v, req.From, err)
	}
	holdAfter := m.holdNamedReset(v, req, plan, err)
	isHeld := m.buildsOnBack(m.id)
	if m.isUndoneNow() && err == nil && !isHeld && len(req.NextKey) == 0 {
		m.count[overOlderBack]++
	}
	if m.isUndoneNow() && (err != nil || isHeld && len(req.NextKey) == 0) {
		if err == nil {
			m.lie("the plan takes a reset over what an undo gave back", "from %s", req.From)
		}
		if !req.KeepDone && !req.DropSignals {
			m.holdRefused("a reset", workflow.ResetFrom(req.From), workflow.NextKey(req.NextKey...))
		}
		return
	}
	if err != nil {
		return
	}
	m.count["reset"]++
	m.changed = "a reset"
	if len(req.NextKey) > 0 {
		m.changed, m.tookNewKey = "a new key", true
	}
	if !m.top.isSimple() || len(req.NextKey) > 0 {
		m.unclear = true // a refund of a child need not speak for its earlier attempts
	}
	if len(req.NextKey) > 0 {
		for _, key := range req.NextKey {
			for _, c := range m.childPrice.ofChild("", pathOf(key), m.standing(pathOf(key))) {
				c.replaced = true
			}
		}
		for _, l := range v.Children { // one that waits may still charge
			m.leftBehind[l.Run] = m.leftBehind[l.Run] || slices.Contains(req.NextKey, l.Record)
		}
	}
	m.moved.replaces(req)
	m.codecs.changeKeys()
	before, n := m.current(""), len(m.charges)
	if req.KeepDone || req.DropSignals {
		if err = m.startAgain(req); err != nil {
			m.lie("the plan takes a reset that the store refuses", "%v", err)
			return
		}
		err = m.play()
	} else {
		err = m.play(workflow.ResetFrom(req.From), workflow.NextKey(req.NextKey...))
	}
	m.holdError(err)
	holdAfter()
	says := fmt.Sprint(plan.Notes, plan.Unknown, plan.Raises)
	for _, p := range plan.Again {
		says += " " + p.Key
	}
	for _, c := range m.charges[n:] {
		for _, was := range before {
			call := c.path[strings.LastIndex(c.path, "/")+1:]
			switch {
			case was.path != c.path && c.what != stepLaid && c.what != stepMoved: // the desk of those names the request, wherever it was moved
			case was.desk != c.desk || was.gen != c.gen || was.back > 0 || was.replaced:
			case was.key != "" && c.key != "":
				m.lie("a "+c.what+" is charged twice after a reset", "%s: first under %s, then under %s", c.path, was.key, c.key)
			case was.key != "" && c.key == "" && strings.Contains(c.path, "/"): // a release took the key away, which no plan can know of a call below a child
			case !strings.Contains(says, call+"#0"):
				m.lie("the plan does not say that a "+c.what+" is made a second time", "%s; it says %s", c.path, says)
			case m.lateCall != nil && !m.lateCall.saysAgain(plan, call):
				m.lie("the plan names a "+c.what+" that stands, and not that it is made again", "%s; it says %s", c.path, says)
			}
		}
	}
}

// namedReset is the reset that a group names for itself, if it does. It is asked for once.
func (m *wordLife) namedReset(v journal.View) (journal.ResetRequest, bool) {
	switch {
	case m.newKeyNext:
		m.newKeyNext = false
		m.count[pairedNewKey]++
		return journal.ResetRequest{From: m.firstCall(), NextKey: []string{m.firstCall()}}, true
	case m.linkLater != nil:
		return m.linkLater.request(v)
	case m.moved != nil:
		return m.moved.request(v)
	case m.childPrice != nil:
		return m.childPrice.request(v)
	case m.options != nil:
		return m.options.request(m, v)
	case m.again != nil:
		return m.again.request(m, v)
	case m.above != nil:
		return m.above.request(m, v)
	}
	return journal.ResetRequest{}, false
}

// holdNamedReset holds the plan of such a reset, and returns what holds the attempt after it.
func (m *wordLife) holdNamedReset(v journal.View, req journal.ResetRequest, plan journal.ResetPlan, err error) (after func()) {
	switch {
	case m.options != nil && v.Generation == 1 && slices.Contains(callsOfOptions, pathOf(req.From)):
		after = m.holdOptions(v, req, plan, err)
	case m.again != nil && v.Generation == 1 && req.From == m.top.steps[0].id+"-back#0" && m.again.isNow():
		after = m.again.hold(m, req, err)
	case m.moved != nil && m.moved.isAsked && v.Attempt == 2 && len(req.NextKey) == 1:
		after = m.moved.hold(req, err)
	}
	if after == nil {
		return func() {}
	}
	return after
}

// isSimple reports whether each step of the body sends its own key and has nothing below
// it: then nothing is unclear after a reset either.
func (b *wordBody) isSimple() bool {
	return b == nil || !b.job && b.next.isSimple() && !slices.ContainsFunc(b.steps, func(s wordStep) bool { return s.what != stepKeyed })
}

// prune lets the store forget all that is old enough to go.
func (m *wordLife) prune() {
	if err := m.whole.keep(m.id); err != nil {
		m.Fatal(err, m.log)
	}
	err := m.st.Prune(m.over.Now().Add(time.Hour), allRuns)
	m.pruned = true
	m.say("pruned, %v", err)
	if err != nil {
		m.Fatal(err)
	}
}

// undoInBetween undoes the order, which may be reset afterwards.
func (m *wordLife) undoInBetween() {
	m.isBetween = true
	res, err := m.runUndo()
	m.isBetween = false
	m.say("undo: %v, passed %v, %v", res.Undone, res.Passed, err)
	m.alone = false // docs/libraries/undo.md: nothing of an undone order goes on
	if err != nil {
		m.cancelUndone()
		refused := errors.Is(err, undo.ErrNotCovered) || errors.Is(err, undo.ErrNotOpened) // that moved nothing
		isBack := m.undos || m.codecs != nil && !refused                                   // some of it may be
		m.unclear, m.isBlurred = m.unclear || isBack, m.isBlurred || isBack
		return
	}
	m.count["undone in between"]++
	m.changed = "an undo"
	m.unclear = true
	m.holdUndone(res.Passed)
}

// holdUndone holds a finished undo to the bank. names are what it leaves to a person.
func (m *wordLife) holdUndone(names []string) {
	for i, c := range m.charges {
		switch {
		case c.back > 1:
			kind := "undo gave a " + c.what + " back twice"
			if m.undoReset { // another way to it than undo alone
				kind += ", after its run was reset"
			}
			m.lie(kind, "charge %d of %s", i, c.path)
		case c.back == 0 && !m.isNamed(c, names):
			m.lie("undo is through, and a "+c.what+" stands that it does not name", "charge %d of %s", i, c.path)
		}
	}
}

// settle undoes the order for good: a person gives back what undo cannot, and names it.
func (m *wordLife) settle() {
	s := m.view().Status
	if s != journal.RunFailed && !s.Ended() {
		m.count["ended "+string(s)]++
		return
	}
	m.calm = true
	isEndedFirst := m.reuses && m.tidies.Intn(3) > 0
	if isEndedFirst {
		m.endForGood()
	}
	var opts []undo.Option
	var names []string
	if name := m.byHand(nil); name != "" {
		names = []string{name}
		opts = append(opts, undo.Skip(name))
	}
	res, err := m.finishUndo(opts...)
	var left *undo.NotCoveredError
	if errors.As(err, &left) {
		names = left.Keys
		names = append(slices.Clone(names), m.giveBackByHand(left)...)
		if name := m.byHand(names); name != "" {
			names = append(slices.Clone(names), name)
		}
		opts = append(opts, undo.Skip(names...))
		res, err = m.finishUndo(opts...)
	}
	m.say("undo at the end: %v, passed %v, %v, by hand %v", res.Undone, res.Passed, err, names)
	if err != nil {
		m.lie("undo does not go through", "%v", err)
		return
	}
	m.count["undone at the end"]++
	m.holdUndone(append(names, res.Passed...))
	if m.reuses {
		if !isEndedFirst {
			m.endForGood()
		}
		return
	}
	if m.prune(); s.Ended() { // the order itself is gone
		return
	}
	plan, err := undo.Plan(bg, m.coded(m.st), m.id, m.actions(), opts...)
	if err != nil {
		m.lie("undo cannot plan after a prune", "%v", err)
	}
	for _, e := range plan.Effects {
		if !e.Undone {
			m.lie("after a prune undo does not know what it gave back", "%s", e.Key)
		}
	}
}

var errDied = errors.New("the process died")

// dyingStore is a store whose process dies after some writes: from then on nothing that it
// does is saved.
type dyingStore struct {
	journal.InlineStore
	mu   sync.Mutex
	left int
	died func() // called when it dies, and maybe again; nil: nobody asks
}

func (d *dyingStore) dead() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.left--; d.left < 0 {
		if d.died != nil {
			d.died()
		}
		return errDied
	}
	return nil
}

// isDead reports whether a write came after the death.
func (d *dyingStore) isDead() bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.left < 0
}

// kill lets the process die now.
func (d *dyingStore) kill() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.left = min(d.left, 0) // one that is dead already, and was met so, stays that
}

func (d *dyingStore) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if err := d.dead(); err != nil {
		return journal.Begun{}, err
	}
	return d.InlineStore.Begin(ctx, req)
}

func (d *dyingStore) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	if err := d.dead(); err != nil {
		return err
	}
	return d.InlineStore.Put(ctx, run, l, recs...)
}

func (d *dyingStore) Reset(ctx context.Context, run workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	if err := d.dead(); err != nil {
		return nil, err
	}
	return d.InlineStore.Reset(ctx, run, l, req)
}

func (d *dyingStore) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if err := d.dead(); err != nil {
		return nil, err
	}
	return d.InlineStore.Settle(ctx, l, s)
}
