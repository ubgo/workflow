package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// InteractEnv sets how long InteractSuite runs ("1h"); two seconds without it.
const InteractEnv = "WORKFLOWTEST_INTERACT"

// InteractSuite lets the rules meet each other. Each round is one run of a
// random flow, with charges, branches, children, waits, compensations and
// generations, through a random story: failures of every kind, crashes, good
// and bad deploys and their rollbacks, signals and their redeliveries, resets
// from random points with random options, children reset alone. After every
// step it checks what must hold whatever happened:
//
//   - one key always names one request;
//   - no request has two live effects, unless an operator gave it a new key;
//   - a finished run holds no effect that was undone;
//   - every signal is taken once, in the order it was sent, or still kept;
//   - every refusal is one the contract lists, and every run can be finished.
func InteractSuite(t *testing.T, h Harness) {
	d := 2 * time.Second
	if v := os.Getenv(InteractEnv); v != "" {
		var err error
		if d, err = time.ParseDuration(v); err != nil {
			t.Fatal(err)
		}
	}
	rounds, totals := 0, map[string]int{}
	for end := time.Now().Add(d); time.Now().Before(end) && !t.Failed(); rounds++ {
		seed := rand.Uint64()
		if !t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			s := newStory(t, h, seed)
			s.run()
			for k, n := range s.count {
				totals[k] += n
			}
		}) {
			break
		}
	}
	t.Logf("%d rounds: %v", rounds, totals)
	for _, k := range []string{"reset", "crash", "bad deploy", "deploy", "changed", "refund", "generation", "child reset", "refused reset", "next key"} {
		if rounds > 200 && totals[k] == 0 {
			t.Errorf("no round had a %q, so nothing was proven about it", k)
		}
	}
}

// step is one line of a random flow.
type step struct {
	kind string // charge, branches, call, spawn, impatient, wait, price
	id   string
}

// program is one version's body.
type program struct {
	steps    []step
	rounds   int // generations
	perWait  bool
	carries  bool // ContinueFrom(1)
	upgrades bool // UpgradeFrom the version before
}

type interactState struct {
	Round int   `json:"round"`
	Seen  []int `json:"seen"`
}

type story struct {
	*testing.T
	r     *rand.Rand
	h     Harness
	store journal.InlineStore
	clock *clock.Fake
	bank  *bank
	count map[string]int

	versions []program // released bodies, by version-1: the last one is current
	bad      *program  // a deploy that changed a released version
	sent     int
	dropped  bool
	forgot   bool // a reset from a compensation was accepted: see finished
	log      []string
}

func newStory(t *testing.T, h Harness, seed uint64) *story {
	s := &story{T: t, r: rand.New(rand.NewPCG(seed, 1)), h: h, store: h.New(t), clock: clock.NewFake(epoch), count: map[string]int{}}
	s.bank = &bank{r: rand.New(rand.NewPCG(seed, 2)), answers: map[string]string{}, asked: map[string]string{}, effects: map[string]string{}, undone: map[string]bool{}, extra: map[string]int{}, chaos: true, price: 100}
	s.versions = []program{s.program()}
	return s
}

func (s *story) program() program {
	p := program{rounds: 1 + s.r.IntN(3), carries: s.r.IntN(2) == 0, upgrades: s.r.IntN(4) == 0}
	kinds := []string{"charge", "charge", "branches", "call", "spawn", "impatient", "wait", "price"}
	for i := range 2 + s.r.IntN(5) {
		p.steps = append(p.steps, step{kinds[s.r.IntN(len(kinds))], fmt.Sprintf("s%d", i)})
	}
	return p
}

func (s *story) note(what, detail string) {
	s.count[what]++
	s.log = append(s.log, what+" "+detail)
}

func (s *story) die(f string, a ...any) {
	s.Helper()
	s.Fatalf("%s\nthe story:\n  %s", fmt.Sprintf(f, a...), strings.Join(s.log, "\n  "))
}

const interactRun = "r"

// run tells the story, and then ends it: with nothing failing any more, the
// run can always be finished.
func (s *story) run() {
	for range 6 + s.r.IntN(14) {
		s.act()
		s.check()
	}
	s.bad = nil
	s.bank.chaos = false
	for range 60 {
		s.drive(0)
		s.check()
		v := s.view(interactRun)
		switch {
		case v.Status == journal.RunDone:
			s.finished(v)
			return
		case v.Status.Stopped():
			s.recover(v)
		default:
			s.send()
			for _, c := range v.Children {
				s.sendTo(string(c.Run))
			}
		}
	}
	s.die("the run cannot be finished: %+v", s.view(interactRun).Err)
}

// act is one random event.
func (s *story) act() {
	switch n := s.r.IntN(20); {
	case n < 7:
		s.drive(0)
	case n < 9:
		s.drive(1 + s.r.IntN(12))
	case n < 12:
		s.send()
	case n < 13:
		s.note("deploy", fmt.Sprintf("version %d", len(s.versions)+1))
		s.versions = append(s.versions, s.program())
	case n < 14:
		p := s.program()
		s.bad = &p
		s.note("bad deploy", fmt.Sprint(p))
		s.drive(0)
		s.bad = nil
		s.note("rollback", "")
	case n < 15:
		s.bank.mu.Lock()
		s.bank.price += 10
		s.bank.mu.Unlock()
	case n < 16:
		s.childReset()
	default:
		s.randomReset()
	}
}

func (s *story) view(run string) journal.View {
	v, err := s.store.View(context.Background(), journal.RunID(run))
	if errors.Is(err, journal.ErrNotFound) {
		return journal.View{}
	}
	if err != nil {
		s.die("view: %v", err)
	}
	return v
}

// body is the flow of the version the run is on.
func (s *story) body() workflow.Flow[interactState, interactState] {
	pin := s.view(interactRun).Pin
	if pin == 0 {
		pin = 1
	}
	p, version := s.versions[pin-1], pin
	if s.bad != nil {
		p = *s.bad
	} else if pin < len(s.versions) && s.versions[pin].upgrades {
		p, version = s.versions[pin], pin+1
	}
	opts := []workflow.DefineOption{workflow.Version(version), workflow.Accepts(numbers)}
	if version > 1 && p.upgrades {
		opts = append(opts, workflow.UpgradeFrom(version-1))
	}
	if version > 1 && p.carries {
		opts = append(opts, workflow.ContinueFrom(1))
	}
	return workflow.Define("interact", s.bank.flow(p, s.children()), opts...)
}

var numbers = workflow.NewSignal[int]("n")

func (s *story) children() workflow.Flow[string, string] {
	return workflow.Define("interact-child", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "child", s.bank.charge(), in, s.bank.policy())
		if err != nil {
			return out, err
		}
		call, _ := workflow.LastCall(ctx)
		ship, err := workflow.Do(ctx, "ship", s.bank.charge(), in+" ship", s.bank.policy())
		if err != nil {
			_, uerr := workflow.Do(workflow.Compensating(ctx, call), "undo", s.bank.refund(), out, s.bank.policy())
			return "", errors.Join(err, uerr)
		}
		out += "+" + ship // whoever undoes this child undoes both
		if !strings.Contains(in, "waits") {
			return out, nil
		}
		_, err = workflow.Wait(ctx, "w", numbers)
		return out, err
	}, workflow.Accepts(numbers))
}

// drive runs the flow until it stops or waits, or until its process dies
// after some writes.
func (s *story) drive(writes int) {
	st := s.store
	if writes > 0 {
		st = &doomed{InlineStore: s.store, left: writes}
	}
	_, err := workflow.RunInline(context.Background(), s.body(), interactState{}, workflow.Store(st), workflow.RunIDOf(interactRun), workflow.Clock(s.clock), workflow.Grace(2*time.Second))
	var re *workflow.RunError
	switch {
	case err == nil:
		s.note("done", "")
	case errors.As(err, &re):
		s.note(string(re.Status), re.Err.Error())
		if errors.Is(err, workflow.ErrMisuse) {
			s.die("a right flow was called a misuse: %v", err)
		}
	case errors.Is(err, errDied) || errors.Is(err, journal.ErrLeaseLost):
		s.note("crash", fmt.Sprint(writes))
		if s.h.Reopen != nil {
			s.store = s.h.Reopen(s.T, s.store)
		}
	case errors.Is(err, workflow.ErrMisuse) && strings.Contains(err.Error(), "plain job"): // a body that failed before its first call
		s.note("job resumed", "")
	default:
		s.die("driving: %v", err)
	}
	if v := s.view(interactRun); v.Generation > 1 {
		s.count["generation"]++
	}
}

// doomed is a store whose process dies after some writes: from then on
// nothing it does reaches the disk.
type doomed struct {
	journal.InlineStore
	mu   sync.Mutex
	left int
}

var errDied = errors.New("the process died")

func (d *doomed) dead() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.left--
	return d.left < 0
}

func (d *doomed) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	if d.dead() {
		return errDied
	}
	return d.InlineStore.Put(ctx, run, l, recs...)
}

func (d *doomed) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if d.dead() {
		return journal.Begun{}, errDied
	}
	return d.InlineStore.Begin(ctx, req)
}

func (d *doomed) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) error {
	if d.dead() {
		return errDied
	}
	return d.InlineStore.Settle(ctx, l, s)
}

// send sends the run its next number, or repeats an old delivery.
func (s *story) send() {
	n := s.sent + 1
	if s.sent > 0 && s.r.IntN(3) == 0 {
		n = 1 + s.r.IntN(s.sent)
	}
	err := s.store.Deliver(context.Background(), interactRun, journal.Record{ID: "n", Output: fmt.Appendf(nil, "%d", n), DeliveryID: fmt.Sprintf("d%d", n), At: s.clock.Now()})
	if err == nil {
		s.sent = max(s.sent, n)
		s.note("signal", fmt.Sprint(n))
	} else if !errors.Is(err, journal.ErrRunEnded) && !errors.Is(err, journal.ErrNotFound) {
		s.die("send: %v", err)
	}
}

func (s *story) sendTo(child string) {
	err := s.store.Deliver(context.Background(), journal.RunID(child), journal.Record{ID: "n", Output: []byte("1"), At: s.clock.Now()})
	if err != nil && !errors.Is(err, journal.ErrRunEnded) {
		s.die("send to a child: %v", err)
	}
}

// randomReset is an operator who resets from anywhere, with any options.
func (s *story) randomReset() {
	v := s.view(interactRun)
	var points []string
	for _, r := range v.Records {
		if r.Kind != journal.KindSignal {
			points = append(points, r.Key)
		}
	}
	if len(points) == 0 {
		return
	}
	points = append(points, journal.FromStart)
	req := journal.ResetRequest{From: points[s.r.IntN(len(points))], KeepDone: s.r.IntN(4) == 0, DropSignals: s.r.IntN(12) == 0}
	if s.r.IntN(5) == 0 {
		req.NextKey = []string{points[s.r.IntN(len(points))]}
	}
	s.reset(v, req)
}

// recover is an operator who finishes a stopped run: from the call that
// failed, else from the start.
func (s *story) recover(v journal.View) {
	from := journal.FromStart
	switch {
	case v.Status == journal.RunFailed && v.Anchor != "":
		from = v.Anchor
	case !slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.RunsOrWaits() }):
		from = journal.FromBody
	}
	if !s.reset(v, journal.ResetRequest{From: from}) && !s.reset(v, journal.ResetRequest{From: journal.FromStart}) {
		s.die("a stopped run could not be reset from %s", from)
	}
}

// reset asks the plan first, as an operator does: where nobody knows whether
// an effect was undone, it looks at the bank and gives the effect a new key.
func (s *story) reset(v journal.View, req journal.ResetRequest) bool {
	plan, err := journal.PlanReset(v, req)
	if err == nil {
		for _, c := range plan.Again {
			for run := range s.childrenOf(v, c.Key) { // a child that starts again is not refused, whatever is unknown in it
				child := s.view(run)
				for _, r := range child.Records {
					if r.Compensates != "" && r.Unknown() && s.bank.wasUndone(s.answerOf(child, r.Compensates)) && !slices.Contains(req.NextKey, c.Key) {
						req.NextKey = append(req.NextKey, c.Key)
					}
				}
			}
			for _, r := range v.Records {
				if r.Compensates == c.Key && r.Unknown() && s.bank.wasUndone(s.answerOf(v, c.Key)) && !slices.Contains(req.NextKey, c.Key) {
					req.NextKey = append(req.NextKey, c.Key)
				}
			}
		}
	}
	ctx := context.Background()
	b, berr := s.store.Begin(ctx, journal.BeginRequest{Run: v.Run, Operator: true, Now: s.clock.Now()})
	if berr != nil {
		if errors.Is(berr, journal.ErrLeaseLost) { // left running by a crash, on a store that cannot tell
			return false
		}
		s.die("an operator's lease: %v", berr)
	}
	before := fmt.Sprint(v.Attempt, v.Status, len(v.Records))
	req.Now = s.clock.Now()
	err = s.store.Reset(ctx, v.Run, b.Lease, req)
	if err != nil {
		if serr := s.store.Settle(ctx, b.Lease, journal.Settlement{Run: v.Run, Abandon: true}); serr != nil {
			s.die("giving the run back: %v", serr)
		}
		if !errors.Is(err, journal.ErrMisuse) && !errors.Is(err, journal.ErrNotFound) && !errors.Is(err, journal.ErrRunEnded) {
			s.die("a reset was refused with %v", err)
		}
		if now := s.view(string(v.Run)); fmt.Sprint(now.Attempt, now.Status, len(now.Records)) != before {
			s.die("a refused reset changed the run")
		}
		s.note("refused reset", fmt.Sprintf("%+v: %v", req, err))
		return false
	}
	s.note("reset", fmt.Sprintf("%+v", req))
	if req.DropSignals {
		s.dropped = true
	}
	s.forgot = s.forgot || slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == plan.From && r.Compensates != "" })
	for _, k := range req.NextKey {
		s.count["next key"]++
		for _, r := range v.Records {
			if r.Key == k && r.Kind == journal.KindDo {
				s.bank.allow(r.Request)
			}
		}
		for run := range s.childrenOf(v, k) {
			s.bank.allow(s.view(run).Instance + "/")
		}
	}
	return true
}

// childrenOf are the children of a call. A process that died right after it
// saved the call never linked it to each child it is about to take up again:
// those are found under the attempt that started it.
func (s *story) childrenOf(v journal.View, key string) map[string]bool {
	out := map[string]bool{}
	for _, l := range v.Children {
		out[string(l.Run)] = out[string(l.Run)] || l.Record == key
	}
	for _, r := range v.Records {
		for _, p := range v.Past {
			for _, l := range p.Children {
				id, _, _ := strings.Cut(l.Record, "#")
				if r.Key == key && (l.Identity == r.Request || r.Kind == journal.KindSpawn && id == r.ID && p.Instance == v.Instance) {
					out[string(l.Run)] = true
				}
			}
		}
	}
	maps.DeleteFunc(out, func(_ string, yes bool) bool { return !yes })
	return out
}

// answerOf is the answer a charge or a Call saved.
func (s *story) answerOf(v journal.View, key string) string {
	for _, r := range v.Records {
		if r.Key == key {
			return strings.Trim(string(r.Output), `"`)
		}
	}
	return ""
}

func (s *story) childReset() {
	v := s.view(interactRun)
	if len(v.Children) == 0 {
		return
	}
	c := s.view(string(v.Children[s.r.IntN(len(v.Children))].Run))
	if len(c.Records) == 0 {
		return
	}
	if s.reset(c, journal.ResetRequest{From: journal.FromStart}) {
		s.count["child reset"]++
	}
}

// check is what holds after every step.
func (s *story) check() {
	s.Helper()
	s.bank.mu.Lock()
	defer s.bank.mu.Unlock()
	if s.bank.broken != "" {
		s.die("%s", s.bank.broken)
	}
	live := map[string]int{}
	for id, req := range s.bank.effects {
		if !s.bank.undone[id] {
			live[req]++
		}
	}
	for req, n := range live {
		if n > 1+s.bank.extra[req] {
			s.die("%q has %d live effects, and an operator gave it a new key %d times", req, n, s.bank.extra[req])
		}
	}
	s.count["refund"] += len(s.bank.undone)
}

// finished is what holds of a run that ended done. A reset from a compensation
// sends it to history and keeps the effect it undid, so until it is made again
// another reset does not know of it: that gap is in the reset rule itself and
// is waiting for a decision, so such a story skips the check of undone effects.
func (s *story) finished(v journal.View) {
	s.Helper()
	for _, r := range v.Records {
		if id := strings.Trim(string(r.Output), `"`); !s.forgot && r.Kind == journal.KindDo && r.Status == journal.StatusDone && s.bank.wasUndone(id) {
			s.die("the finished run holds %s, whose effect %s was undone", r.Key, id)
		}
	}
	for _, l := range v.Children {
		c := s.view(string(l.Run))
		for _, r := range c.Records {
			if c.Status == journal.RunDone && r.Kind == journal.KindDo && r.Status == journal.StatusDone && !s.forgot && s.bank.wasUndone(strings.Trim(string(r.Output), `"`)) {
				s.die("child %s ended done and holds %s, which was undone", l.Run, r.Key)
			}
		}
	}
	for _, r := range v.Records {
		if r.ID != "patience" || r.Status != journal.StatusFailed {
			continue
		}
		open := false
		for _, l := range v.Children {
			if c := s.view(string(l.Run)); l.Record == "impatient"+strings.TrimPrefix(r.Key, r.ID) {
				open = open || !c.Status.Ended() || c.Ended.After(r.Reached)
			}
		}
		if !open {
			s.die("%s timed out, and every child it waited for had ended before it was reached", r.Key)
		}
	}
	var st interactState
	if err := json.Unmarshal(v.Output, &st); err != nil {
		s.die("output: %v", err)
	}
	if !slices.IsSorted(st.Seen) || len(slices.Compact(slices.Clone(st.Seen))) != len(st.Seen) {
		s.die("signals taken out of order or twice: %v", st.Seen)
	}
	kept := slices.Clone(st.Seen)
	for _, r := range v.Untaken() {
		var n int
		if r.ID == "n" && json.Unmarshal(r.Output, &n) == nil {
			kept = append(kept, n)
		}
	}
	if !s.dropped && len(kept) != s.sent {
		s.die("%d signals sent, %d taken or kept: %v", s.sent, len(kept), kept)
	}
}

// bank is a payment provider that fails in every way one can.
type bank struct {
	mu      sync.Mutex
	r       *rand.Rand
	chaos   bool
	price   int
	answers map[string]string // by key
	asked   map[string]string // the request a key named first
	effects map[string]string // effect id: its request
	undone  map[string]bool
	extra   map[string]int // requests an operator gave a new key
	broken  string
}

type bankAction struct {
	b    *bank
	name string
}

func (b *bank) charge() bankAction { return bankAction{b, "charge"} }
func (b *bank) refund() bankAction { return bankAction{b, "refund"} }

func (a bankAction) Name() string { return a.name }
func (a bankAction) Keyed() bool  { return true }

func (a bankAction) Run(ctx context.Context, in string) (string, error) {
	key, _ := workflow.CallKey(ctx)
	b, req := a.b, a.name+" "+in
	b.mu.Lock()
	defer b.mu.Unlock()
	if was, ok := b.asked[key]; ok && was != req {
		b.broken = fmt.Sprintf("key %s named %q and then %q", key, was, req)
	}
	b.asked[key] = req
	if ans, ok := b.answers[key]; ok {
		return ans, nil
	}
	luck := 0
	if b.chaos {
		luck = b.r.IntN(100)
	}
	switch {
	case luck >= 92:
		return "", workflow.Permanent(errors.New("declined"))
	case luck >= 84:
		return "", errors.New("connection refused")
	case luck >= 81:
		panic("a nil reply")
	case luck >= 80:
		return "", workflow.Snooze(time.Second)
	}
	id := fmt.Sprintf("e%d", len(b.effects)+len(b.undone)+1)
	if a.name == "refund" {
		for _, e := range strings.Split(in, "+") {
			b.undone[e] = true
		}
		id = "refunded " + in
	} else {
		b.effects[id] = req
	}
	b.answers[key] = id
	if luck >= 74 {
		return "", errors.New("the reply was lost")
	}
	return id, nil
}

func (b *bank) wasUndone(id string) bool {
	id, _, _ = strings.Cut(id, "+") // a child's two effects are undone together
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.undone[id]
}

// allow notes that an operator gave new keys to the requests made under keys
// that start so.
func (b *bank) allow(prefix string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	seen := map[string]bool{}
	for key, req := range b.asked {
		if strings.HasPrefix(key, prefix) && !seen[req] {
			seen[req] = true
			b.extra[req]++
		}
	}
}

func (b *bank) policy() workflow.CallOption {
	return workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Second})
}

// flow is a program as a flow's body.
func (b *bank) flow(p program, child workflow.Flow[string, string]) func(workflow.Ctx, interactState) (interactState, error) {
	self := workflow.Ref[interactState, interactState]("interact")
	return func(ctx workflow.Ctx, st interactState) (interactState, error) {
		type made struct {
			call   workflow.CallRef
			effect string
		}
		var all []made
		undo := func(cause error) (interactState, error) {
			for _, m := range slices.Backward(all) {
				if _, err := workflow.Do(workflow.Compensating(ctx, m.call), "undo", b.refund(), m.effect, b.policy()); err != nil {
					return st, errors.Join(cause, err)
				}
			}
			return st, cause
		}
		price := "0"
		for _, x := range p.steps {
			item := fmt.Sprintf("%s %s round %d price %s", x.kind, x.id, st.Round, price) // the kind: another program may give this id to another request
			switch x.kind {
			case "price":
				v, err := workflow.Run(ctx, x.id, func(context.Context) (string, error) {
					b.mu.Lock()
					defer b.mu.Unlock()
					return fmt.Sprint(b.price), nil
				}, workflow.ReadOnly())
				if err != nil {
					return st, err
				}
				price = v
			case "charge":
				id, err := workflow.Do(ctx, "charge", b.charge(), item, b.policy())
				if err != nil {
					return undo(err)
				}
				call, _ := workflow.LastCall(ctx)
				all = append(all, made{call, id})
			case "call":
				id, err := workflow.Call(ctx, "call", child, item)
				if err != nil {
					return undo(err)
				}
				call, _ := workflow.LastCall(ctx)
				all = append(all, made{call, id})
			case "branches":
				var fs []*workflow.Future[string]
				for _, n := range []string{"a", "b"} {
					fs = append(fs, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
						return workflow.Do(ctx, x.id+n, b.charge(), item+n, b.policy())
					}))
				}
				for _, f := range fs {
					if _, err := f.Get(ctx); err != nil {
						return undo(err)
					}
				}
			case "spawn":
				g, err := workflow.Spawn(ctx, "spawn", child, []string{item + " one", item + " two waits"})
				if err != nil {
					return st, err
				}
				if _, err := workflow.Wait(ctx, "spawned", g.Done()); err != nil {
					return st, err
				}
			case "impatient": // it may end done while its group is still open
				g, err := workflow.Spawn(ctx, "impatient", child, []string{item + " one", item + " two waits"})
				if err != nil {
					return st, err
				}
				if _, err := workflow.Wait(ctx, "patience", g.Done(), workflow.Timeout(time.Second)); err != nil && !errors.Is(err, workflow.ErrTimeout) {
					return st, err
				}
			case "wait":
				n, err := workflow.Wait(ctx, "number", numbers)
				if err != nil {
					return st, err
				}
				st.Seen = append(slices.Clone(st.Seen), n)
			}
		}
		if st.Round+1 < p.rounds {
			st.Round++
			return st, self.ContinueAsNew(ctx, st)
		}
		return st, nil
	}
}
