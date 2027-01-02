package engine_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

// A random search over orders, payments and refunds. Each seed is one story: a shop
// written one of many ways (choices), a payment provider that says no, answers
// late or loses its reply (this file), the shop's flows, in which any step may
// fail (random_orders_flows_test.go), and an operator who resets, cancels, pauses
// and signals at random, and otherwise does what the engine's refusals tell them to
// (random_orders_operator_test.go). Whatever they do, this holds:
//
//   - "twice": nothing is charged again while an earlier charge of it stands, but
//     for a charge the operator let go: with a NextKey, or by a reset of a run
//     below the order by itself.
//   - "shipped unpaid": no order ships whose payment was given back.
//   - "not on the list", "not given back": a refusal names every run with a
//     charge that stands, and says of none that it was given back when it was not.
//   - "changed": a run stops as changed only with a question about such charges.
//   - "no way on", "never ends": the words of every refusal lead on, to a reset
//     that is taken or to a new order.
//
// The names in quotes are the kinds of a fault, as the test prints them, each with
// the shortest story that has it. ORDER_LIVES picks the seeds, "first+how many":
//
//	ORDER_LIVES=17+1 go test ./engine -run TestRandomOrdersOnTheEngine
//
// ORDER_DRAWS=1 with -v prints what each story drew. A seed means its story only as
// long as the draws keep their order and their number: a change of either gives
// every seed another story. Runs that go on at the same time may draw in either
// order, so a story with two such runs may differ from one time to the next.
func TestRandomOrdersOnTheEngine(t *testing.T) {
	from, n := int64(1), int64(300)
	if s := os.Getenv("ORDER_LIVES"); s != "" {
		if _, err := fmt.Sscanf(s, "%d+%d", &from, &n); err != nil {
			t.Fatalf("ORDER_LIVES=%q: %v; want the first seed and how many, like 17+1", s, err)
		}
	}
	type found struct {
		times, lines int // lines of the shortest story
		story        string
	}
	faults, over := map[string]found{}, 0
	for seed := from; seed < from+n; seed++ {
		ok := t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) {
			s := newOrderSim(t, seed)
			s.live()
			s.r.idle(s.r.eng)
			s.mu.Lock()
			defer s.mu.Unlock()
			if os.Getenv("ORDER_DRAWS") != "" {
				t.Logf("draws of %d: %s", seed, strings.Join(s.draws, " "))
			}
			if s.over {
				over++
			}
			if s.fault == "" {
				return
			}
			f := faults[s.kind]
			if f.times++; f.story == "" || len(s.log) < f.lines {
				f.lines, f.story = len(s.log), fmt.Sprintf("seed %d %+v\n%s", seed, s.choices, strings.Join(s.log, "\n"))
			}
			faults[s.kind] = f
		})
		if !ok {
			break
		}
	}
	if t.Logf("%d of %d orders went no further", over, n); over == 0 && n >= 100 {
		t.Error("no order was ever refused over a compensation")
	}
	for kind, f := range faults {
		t.Errorf("%s: %d times, shortest:\n%s", kind, f.times, f.story)
	}
}

// orderSim is one story.
type orderSim struct {
	r       *rig
	choices choices
	order   workflow.RunRef // the run the operator looks after: an order, or what called it

	mu       sync.Mutex // of all below: the flows' passes and the operator use them at once
	rnd      *rand.Rand
	draws    []string // "what was drawn/out of how many"
	log      []string // the story so far
	payments []*payment
	answers  map[string]string       // by idempotency key: how the provider answered it for good, "ok" or "no"
	alone    map[workflow.RunID]bool // runs the operator reset by themselves: what they charge is their own act
	kind     string                  // of the fault
	fault    string                  // the first one; "": none
	over     bool                    // it goes no further: the operator made a new order
}

// payment is a charge the provider made.
type payment struct {
	key, label string // the idempotency key, and what is paid for
	run        workflow.RunID
	attempt    int  // of run, when it last asked
	refunded   bool // given back
	agreed     bool // the operator let another one go beside it
}

// choices are how the shop is written, drawn once for a story.
type choices struct {
	leaf         leafMode  // what pay does after its charge: more charges below it
	leafOpts     childOpts // of a leaf that is called; a spawned one takes only detached
	spawnWaits   bool      // pay waits for the leaves it spawned
	leafWaits    bool      // a leaf waits for a signal before it charges
	own          undoMode  // how pay gives back its own charge when it fails
	ownOpts      childOpts // of the refund flow it calls
	refundWaits  bool      // the refund flow waits for a signal first
	void         undoMode  // how the order gives back pay's charges, and all below it, when it fails
	voidOpts     childOpts // of the refund flow it calls
	payOpts      childOpts // of the order's call of pay
	secondMonth  bool      // pay continues as new once and charges again
	belowAnother bool      // the order is itself a call of another run
	tries        int       // of a charge or a refund whose reply is lost
	twoLeaves    bool      // two are spawned, not one
}

// leafMode is how pay makes the charges below it.
type leafMode int

const (
	noLeaf leafMode = iota
	leafCalled
	leavesSpawned
)

func (m leafMode) String() string { return [...]string{"none", "called", "spawned"}[m] }

// undoMode is how a charge is given back.
type undoMode int

const (
	noUndo         undoMode = iota // it is not: the operator has to look
	undoneByAction                 // by an action of the flow that compensates
	undoneByFlow                   // by a flow it calls
)

func (m undoMode) String() string { return [...]string{"not", "by an action", "by a flow"}[m] }

// childOpts are the options of a call.
type childOpts struct{ timeout, detached bool }

// childOptsOf reads them from a draw out of four.
func childOptsOf(draw int) childOpts { return childOpts{timeout: draw&1 != 0, detached: draw&2 != 0} }

func (o childOpts) options() (opts []workflow.ChildOption) {
	if o.timeout {
		opts = append(opts, workflow.Timeout(time.Minute))
	}
	if o.detached {
		opts = append(opts, workflow.Detach())
	}
	return opts
}

// newOrderSim draws the shop of a seed, starts its worker and its order.
func newOrderSim(t *testing.T, seed int64) *orderSim {
	s := &orderSim{r: newFakeRig(t), rnd: rand.New(rand.NewSource(seed)), answers: map[string]string{}, alone: map[workflow.RunID]bool{}}
	c := &s.choices
	c.leaf = leafMode(s.rand(3))
	leafOpts := s.rand(4)
	c.leafOpts, c.spawnWaits = childOptsOf(leafOpts), leafOpts&1 != 0
	c.leafWaits = s.rand(2) == 1
	c.own = undoMode(s.rand(3))
	c.ownOpts = childOptsOf(s.rand(4))
	c.refundWaits = s.rand(2) == 1
	c.void = undoMode(s.rand(3))
	c.voidOpts = childOptsOf(s.rand(4))
	c.payOpts = childOptsOf(s.rand(4))
	c.secondMonth = s.rand(4) == 3
	c.belowAnother = s.rand(2) == 1
	c.tries = 1 + s.rand(2)
	c.twoLeaves = s.rand(3) == 2

	leaf, refund := s.leafFlow(), s.refundFlow()
	pay := s.payFlow(leaf, refund)
	order := s.orderFlow(pay, refund)
	top := s.topFlow(order)
	s.r.worker(s.r.eng, defs(leaf, refund, pay, order, top))
	first := order
	if c.belowAnother {
		first = top
	}
	h, err := first.Start(s.r.ctx, s.r.eng, in{ID: "o"})
	if err != nil {
		t.Fatal(err)
	}
	s.order = h.Ref()
	return s
}

// rand draws one of 0 to n-1.
func (s *orderSim) rand(n int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.randLocked(n)
}

func (s *orderSim) randLocked(n int) int {
	v := s.rnd.Intn(n)
	s.draws = append(s.draws, fmt.Sprintf("%d/%d", v, n))
	return v
}

// oneIn is true once in n draws.
func (s *orderSim) oneIn(n int) bool { return s.rand(n) == 0 }

// logf adds a line to the story.
func (s *orderSim) logf(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logfLocked(format, args...)
}

func (s *orderSim) logfLocked(format string, args ...any) {
	s.log = append(s.log, fmt.Sprintf(format, args...))
}

// fail keeps the first fault: a rule of the test that did not hold.
func (s *orderSim) fail(kind, format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failLocked(kind, format, args...)
}

func (s *orderSim) failLocked(kind, format string, args ...any) {
	if s.fault == "" {
		s.kind, s.fault = kind, fmt.Sprintf(format, args...)
		s.logfLocked("!!! %s: %s", kind, s.fault)
	}
}

// view reads a run's history.
func (s *orderSim) view(id workflow.RunID) (journal.View, error) {
	return history.Read(s.r.ctx, s.r.eng.Backend(), workflow.RunRef{ID: id})
}

// reply is what the provider makes of a request.
type reply int

const (
	acts          reply = iota
	declines            // for good: under this key it always will
	losesRequest        // nothing is done, and the caller cannot know
	losesResponse       // it is done, and the caller cannot know
)

// replyLocked draws one: once in outOf it declines, requests times in outOf it loses
// the request, once the response, and else it acts.
func (s *orderSim) replyLocked(outOf, requests int) reply {
	switch x := s.randLocked(outOf); {
	case x == 0:
		return declines
	case x <= requests:
		return losesRequest
	case x == requests+1:
		return losesResponse
	}
	return acts
}

var errDeclined = workflow.Permanent(errors.New("no"))

// charge is the provider's charge of label for a run. Under a key it answered for
// good it answers the same again.
func (s *orderSim) charge(ctx context.Context, run workflow.RunID, label string) (out, error) {
	key, _ := workflow.CallKey(ctx)
	attempt := -1
	if v, err := s.view(run); err == nil {
		attempt = v.Attempt
	}
	agreed := s.resetAlone(run)
	s.r.fk.Advance(time.Millisecond)
	defer s.r.fk.Advance(time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.answers[key] {
	case "ok":
		for _, p := range s.payments {
			if p.key == key {
				p.run, p.attempt = run, attempt
				s.logfLocked("  charge %s %s a%d: stored (refunded %v)", label, run, attempt, p.refunded)
			}
		}
		return out{}, nil
	case "no":
		return out{}, errDeclined
	}
	how := s.replyLocked(10, 1)
	switch how {
	case declines:
		s.answers[key] = "no"
		s.logfLocked("  charge %s: no", label)
		return out{}, errDeclined
	case losesRequest:
		s.logfLocked("  charge %s: lost, not made", label)
		return out{}, errLostReply
	}
	for _, p := range s.payments {
		if p.label == label && !p.refunded && !p.agreed && !agreed {
			s.failLocked("twice", "%s charged under %s while %s of %s a%d stands", label, key, p.key, p.run, p.attempt)
		}
	}
	s.answers[key] = "ok"
	s.payments = append(s.payments, &payment{key: key, label: label, run: run, attempt: attempt, agreed: agreed})
	s.logfLocked("  charge %s %s a%d: made", label, run, attempt)
	if how == losesResponse {
		s.logfLocked("  (reply lost)")
		return out{}, errLostReply
	}
	return out{}, nil
}

// whose is what a refund gives back.
type whose string

const (
	ownCharge whose = "own"  // the charge of a run itself, of its generation
	allBelow  whose = "void" // those of a run and of all below it
)

// refund is the provider's refund of what a run charged.
func (s *orderSim) refund(ctx context.Context, what whose, run workflow.RunID) (out, error) {
	key, _ := workflow.CallKey(ctx)
	back := s.paidBy(run, what == allBelow)
	if what == ownCharge {
		v, _ := s.view(run)
		back = slices.DeleteFunc(back, func(p *payment) bool { return strings.Contains(p.label, "+") != (v.Generation == 2) })
	}
	s.r.fk.Advance(time.Millisecond)
	defer s.r.fk.Advance(time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.answers[key] == "ok" {
		s.logfLocked("  %s of %s: stored", what, run)
		return out{}, nil
	}
	how := s.replyLocked(8, 2)
	switch how {
	case declines: // for now: a later request under the key draws again
		s.logfLocked("  %s of %s: no", what, run)
		return out{}, errDeclined
	case losesRequest:
		s.logfLocked("  %s of %s: lost, not made", what, run)
		return out{}, errLostReply
	}
	n := 0
	for _, p := range back {
		if !p.refunded {
			p.refunded = true
			n++
		}
	}
	s.answers[key] = "ok"
	s.logfLocked("  %s of %s: gave back %d", what, run, n)
	if how == losesResponse {
		s.logfLocked("  (reply lost)")
		return out{}, errLostReply
	}
	return out{}, nil
}

// paidBy are the charges of the last attempt of a run, and with below also those of
// the runs it called.
func (s *orderSim) paidBy(run workflow.RunID, below bool) (ps []*payment) {
	v, err := s.view(run)
	if err != nil {
		return nil
	}
	s.mu.Lock()
	for _, p := range s.payments {
		if p.run == run && p.attempt == v.Attempt {
			ps = append(ps, p)
		}
	}
	s.mu.Unlock()
	if !below {
		return ps
	}
	children := slices.Clone(v.Children)
	for _, earlier := range v.Past {
		if earlier.Continued && earlier.Attempt == v.Attempt {
			children = append(children, earlier.Children...)
		}
	}
	for _, c := range children {
		ps = append(ps, s.paidBy(c.Run, true)...)
	}
	return ps
}
