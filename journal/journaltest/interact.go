package journaltest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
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

// InteractSeedEnv repeats the round of one seed, which a failure prints.
const InteractSeedEnv = "WORKFLOWTEST_INTERACT_SEED"

// InteractSuite lets the rules meet each other. Each round is one run of a
// random flow, with charges, branches, children that have sagas and children of
// their own, waits, stops, compensations made in every kind of call, and
// generations, through a random
// story: failures of every kind, crashes, good and bad deploys and their
// rollbacks, signals and their redeliveries, a key service that comes and goes,
// keys that rotate, resets from random points with random options, several in a
// row, children reset alone. Where a refund nobody knows about is in the way an
// operator sends it once more; where a run can go no further he settles or
// accepts what the refusal lists, and starts a new one. After every step it checks
// what must hold whatever happened:
//
//   - one key always names one request;
//   - no request has two live effects, unless an operator gave a new key to one
//     that stood;
//   - a compensation that is done undid the effect it names, in the run and in
//     every child: no refund is reported and never sent;
//   - nothing is given back twice, also not by the undo of a run that gave back a charge
//     whose outcome it did not know, and after such an undo nothing it could reach stands;
//   - a flow that hears a permanent error of a charge in a Do, or of a child it calls, finds no charge of it
//     standing at the bank, so it may pay another way;
//   - what a refusal lists is all that stands, so nothing is charged twice by the
//     new run without a word;
//   - a plan that is allowed names each effect that stands and that the reset asks for
//     under another key, or may leave behind in a child, and each of an older attempt
//     that nobody knows about;
//   - a later generation that comes with another input charges its order a second time only
//     when the plan of the reset had named the first charge;
//   - a finished run, and a finished child, holds no effect that was undone;
//   - every signal is taken once, in the order it was sent, or still kept;
//   - no payload of an encrypted run is saved in the clear;
//   - every refusal is one the contract lists, and every run can be finished.
//
// In two stories of five the bank forgets the key of a charge that is long done: asked
// again under it, it refuses, or charges a second time.
//
// In three of seven an action, and the body of a plain job, now and then says a definite
// no before it reads its key, after an earlier try has done the work.
//
// Half of the refunds name the order and not the charge, so a refund of a new
// charge under the key of the old one would give nothing back.
//
// It searches for as long as InteractEnv says, two seconds without it. A search of
// more than a thousand rounds fails when one kind of story never came up; a shorter
// one only logs how often each did, so the search that counts for a release is that
// of an hour.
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
		if v := os.Getenv(InteractSeedEnv); v != "" {
			var err error
			if seed, err = strconv.ParseUint(v, 10, 64); err != nil {
				t.Fatalf("%s names no seed: %v", InteractSeedEnv, err)
			}
		}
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
	stories := interactStories
	if h.Undo != nil {
		stories = append(slices.Clone(stories), "undone", "new order, undone")
	}
	for _, k := range stories {
		if rounds > 1000 && totals[k] == 0 {
			t.Errorf("no round had a %q, so nothing was proven about it", k)
		}
	}
}

// interactStories are what some story of a thousand must have come to.
var interactStories = []string{
	"reset", "crash", "bad deploy", "deploy", "changed", "refund", "generation", "child reset",
	"refused reset", "next key", "next key of an earlier attempt", "item named", "inside a child", "from the refund", "refused forward",
	"new order, settled", "new order, accepted", "stopped child", "given back", "rotation",
	"timed out call", "resets in a row", "refund by order", "spawned refund",
	"charge closed after the work", "refund closed after the work", "job closed after the work",
	"paid another way", "given back and paid another way", "believed a no",
	"charge of a later generation", "unclear charge given back", "given back after a no to an older charge",
	"charged again by a later generation", "older work of a failed child given back", "another card after a no",
	"key forgotten", "refused after done", "left with another input",
}

// step is one line of a random flow.
type step struct {
	kind string // a key of bankSteps
	id   string
}

// program is one version's body.
type program struct {
	steps    []step
	rounds   int  // generations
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
	resets   int    // in a row, with no pass between
	vault    *vault // nil while payloads are JSON
	log      []string

	name  string                // of the run: another one once an order is given up
	given []string              // the runs given up
	why   *journal.ForwardError // the last reset was refused for good

	// swaps: each program ends with a "swap", so that a reset is often allowed
	// with KeepDone alone. The seed decides and no draw is spent on it: the
	// stories of the seeds that tests keep stay as they were.
	swaps bool
	// older: the operator also names calls of earlier attempts for NextKey. The
	// seed decides, as for swaps.
	older bool
	// forgetful: the bank forgets the key of a charge now and then, long after the
	// charge was saved as done. The seed decides, as for swaps, and draws of its own.
	forgetful *rand.Rand // nil: it forgets none
	// mayRenew are the renewals that stand and that the plan just made names.
	mayRenew []string
}

func newStory(t *testing.T, h Harness, seed uint64) *story {
	s := &story{
		T:     t,
		r:     rand.New(rand.NewPCG(seed, 1)),
		h:     h,
		store: h.New(t),
		clock: clock.NewFake(epoch),
		count: map[string]int{},
		name:  "r",
		swaps: seed%3 == 1,
		older: seed%4 == 3,
	}
	s.bank = &bank{
		r:        rand.New(rand.NewPCG(seed, 2)),
		answers:  map[string]string{},
		asked:    map[string]string{},
		effects:  map[string]string{},
		made:     map[string][]string{},
		undone:   map[string]bool{},
		together: map[string]bool{},
		last:     map[string]string{},
		unmade:   map[string]bool{},
		forgot:   map[string]bool{},
		acted:    map[string]bool{},
		closed:   map[string]int{},
		writeOff: map[string]bool{},
		extra:    map[string]int{},
		told:     map[string]bool{},
		chaos:    true,
		price:    100,
		hasty:    s.r.IntN(2) == 0,
	}
	s.bank.stop = s.stopChild
	if seed%5 < 2 {
		s.forgetful = rand.New(rand.NewPCG(seed, 4))
	}
	if seed%7%3 == 0 { // draws of its own too, and a step more: isClosed
		s.bank.closing = rand.New(rand.NewPCG(seed, 5))
	}
	if n := seed % 11; n > 2 && n < 9 { // and these too: payAnotherWay
		s.bank.paying = rand.New(rand.NewPCG(seed, 6))
	}
	if seed%13 < 8 { // a step more: payUnsurely
		s.bank.unclear = rand.New(rand.NewPCG(seed, 7))
	}
	if n := seed % 17; n > 4 && n < 13 { // and one more: renewFlow
		s.bank.renewing = rand.New(rand.NewPCG(seed, 8))
	}
	if seed%19 < 10 { // and one more: payFromShelf
		s.bank.shelf, s.bank.twoCards = rand.New(rand.NewPCG(seed, 9)), seed/19%2 == 0
	}
	if s.r.IntN(2) == 0 {
		s.vault = newVault(rand.New(rand.NewPCG(seed, 3)))
	}
	s.versions = []program{s.program()}
	return s
}

// program is what the next version of the flow does.
func (s *story) program() program {
	p := s.steps()
	if s.swaps {
		p.steps = append(p.steps, step{"swap", fmt.Sprintf("s%d", len(p.steps))})
	}
	if s.bank.closing != nil {
		p.steps = append([]step{{"job", "j"}}, p.steps...)
	}
	if s.bank.paying != nil {
		p.steps = append([]step{{"other", "o"}}, p.steps...)
	}
	if s.bank.unclear != nil {
		p.steps = append([]step{{"unsure", "u"}}, p.steps...)
	}
	if s.bank.renewing != nil {
		p.steps = append([]step{{"renew", "n"}}, p.steps...)
	}
	if s.bank.shelf != nil {
		p.steps = append([]step{{"shelf", "g"}}, p.steps...)
	}
	return p
}

// steps draws the steps of a program.
func (s *story) steps() program {
	p := program{rounds: 1 + s.r.IntN(3), carries: s.r.IntN(2) == 0, upgrades: s.r.IntN(4) == 0}
	kinds := []string{
		"charge", "charge", "branches", "call", "deep", "wide", "again", "cards", "booked", "chit", "hold",
		"payouts", "spawn", "impatient", "hurry", "stoppable", "wait", "price",
	}
	if s.r.IntN(5) == 0 { // short: a rare refund, and what may fail after it
		rare := []string{"cards", "hold", "again"}
		p.steps = []step{{rare[s.r.IntN(len(rare))], "s0"}, {"charge", "s1"}, {"charge", "s2"}, {"charge", "s3"}}
		s.bank.flaky = true
		return p
	}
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
	s.Fatalf("%s\nthe story:\n  %s\nthe bank:\n  %s", fmt.Sprintf(f, a...), strings.Join(s.log, "\n  "), strings.Join(s.bank.did, "\n  "))
}

// run tells the story, and then ends it: with nothing failing any more, the
// run can always be finished.
func (s *story) run() {
	for range 6 + s.r.IntN(14) {
		s.act()
		s.forget()
		s.check()
	}
	s.bad = nil
	s.bank.calm()
	if s.vault != nil {
		s.vault.calm()
	}
	for range 80 {
		s.drive(0)
		s.check()
		v := s.view(s.name)
		switch {
		case v.Status == journal.RunDone:
			s.finished(v)
			s.undoRun(v)
			return
		case v.Status.Stopped():
			s.recover(v)
		default:
			s.send()
			for _, c := range s.family(v) {
				s.sendTo(c)
			}
		}
	}
	s.die("the run cannot be finished: %+v", s.view(s.name).Err)
}

// act is one random event.
func (s *story) act() {
	n := s.r.IntN(27)
	switch {
	case n >= 26:
		s.spawnedRefund()
	case n >= 25:
		s.rotate()
	case n >= 24:
		s.stranger()
	case n >= 22:
		s.halt()
	case n >= 20:
		if all := s.family(s.view(s.name)); len(all) > 0 {
			s.sendTo(all[s.r.IntN(len(all))])
		}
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

func (s *story) read(run journal.RunID) (journal.View, error) {
	return s.store.View(context.Background(), run)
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
	pin := s.view(s.name).Pin
	if pin == 0 {
		pin = 1
	}
	p, version := s.versions[pin-1], pin
	if s.bad != nil {
		p = *s.bad
	} else if pin < len(s.versions) && s.versions[pin].upgrades {
		p, version = s.versions[pin], pin+1
	}
	opts := []workflow.DefineOption{workflow.Version(version), workflow.Accepts(numbers, halt)}
	if version > 1 && p.upgrades {
		opts = append(opts, workflow.UpgradeFrom(version-1))
	}
	if version > 1 && p.carries {
		opts = append(opts, workflow.ContinueFrom(1))
	}
	return workflow.Define("interact", s.bank.flow(p), opts...)
}

// drive runs the flow until it stops or waits, or until its process dies
// after some writes.
func (s *story) drive(writes int) {
	st := s.store
	if writes > 0 {
		st = &doomed{InlineStore: s.store, left: writes}
	}
	if s.vault != nil {
		st = journal.WithCodec(st, s.vault)
	}
	s.resets = 0
	held := s.view(s.name).Status == journal.RunRunning // by a pass that died
	_, err := workflow.RunInline(
		context.Background(),
		s.body(),
		interactState{},
		workflow.Store(st),
		workflow.RunIDOf(workflow.RunID(s.name)),
		workflow.Clock(s.clock),
		workflow.Grace(2*time.Second),
		workflow.WithErrors(interactCodes),
	)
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
		} else if f, ok := s.store.(interface{ Forget() }); ok { // the process that held the run is gone, and its holds with it
			f.Forget()
		}
	case errors.Is(err, workflow.ErrMisuse) && strings.Contains(err.Error(), "plain job"): // a body that failed before its first call
		s.note("job resumed", "")
	case errors.Is(err, errKeyService):
		s.note("given back", err.Error())
		if v := s.view(s.name); v.Status == journal.RunRunning && !held && writes == 0 { // a process that dies gives nothing back
			s.die("a run given back is still held: %+v", v)
		}
	default:
		s.die("driving: %v", err)
	}
	if v := s.view(s.name); v.Generation > 1 {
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

func (d *doomed) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if d.dead() {
		return nil, errDied
	}
	return d.InlineStore.Settle(ctx, l, s)
}

// send sends the run its next number, or repeats an old delivery.
func (s *story) send() {
	n := s.sent + 1
	if s.sent > 0 && s.r.IntN(3) == 0 {
		n = 1 + s.r.IntN(s.sent)
	}
	_, err := s.store.Deliver(context.Background(), journal.RunID(s.name), s.signal(s.name, "n", fmt.Sprint(n), fmt.Sprintf("d%d", n)))
	if err == nil {
		s.sent = max(s.sent, n)
		s.note("signal", fmt.Sprint(n))
	} else if !errors.Is(err, journal.ErrRunEnded) && !errors.Is(err, journal.ErrNotFound) {
		s.die("send: %v", err)
	}
}

func (s *story) sendTo(child string) {
	_, err := s.store.Deliver(context.Background(), journal.RunID(child), s.signal(child, "n", "1", ""))
	if err != nil && !errors.Is(err, journal.ErrRunEnded) {
		s.die("send to a child: %v", err)
	}
}

// signal is a signal to a run as its host keeps it.
func (s *story) signal(run, name, payload, delivery string) journal.Record {
	r := journal.Record{ID: name, Output: []byte(payload), DeliveryID: delivery, At: s.clock.Now()}
	if s.vault != nil {
		b, err := s.vault.codec.Marshal(context.Background(), s.info(s.view(run), journal.PayloadSignal), json.RawMessage(payload))
		if err != nil {
			s.die("sealing a signal: %v", err)
		}
		r.Output, r.Codec = b, s.vault.Name()
	}
	return r
}

// halt asks the run to stop what it runs in a child, as a cancel button does.
func (s *story) halt() {
	_, err := s.store.Deliver(context.Background(), journal.RunID(s.name), s.signal(s.name, "halt", `"asked"`, ""))
	if err == nil {
		s.note("halt", "")
	} else if !errors.Is(err, journal.ErrRunEnded) && !errors.Is(err, journal.ErrNotFound) {
		s.die("halt: %v", err)
	}
}

// stopChild forwards a stop to the child of this key: what a flow's action does.
func (s *story) stopChild(key, delivery string) error {
	for _, l := range s.view(s.name).Children {
		if c := s.view(string(l.Run)); c.Key == key {
			_, err := s.store.Deliver(context.Background(), l.Run, s.signal(string(l.Run), "halt", `"forwarded"`, delivery))
			if errors.Is(err, journal.ErrRunEnded) {
				return nil
			}
			return err
		}
	}
	return fmt.Errorf("no child has the key %s", key)
}

// spawnedRefund is an author who undoes a charge with a Spawn, which the
// library refuses before a child starts: nothing says that the charge is gone.
func (s *story) spawnedRefund() {
	run, charged := journal.RunID(fmt.Sprintf("spawned-%d", len(s.log))), ""
	kids := s.bank.flows()
	fl := workflow.Define("interact-spawned", func(ctx workflow.Ctx, in string) (string, error) {
		id, err := workflow.Do(ctx, "charge", s.bank.charge(), in)
		if err != nil {
			return "", err
		}
		charged = id
		ref, _ := workflow.LastCall(ctx)
		_, _ = workflow.Spawn(workflow.Compensating(ctx, ref), "undo", kids.unbook, []string{id})
		return "the error is lost", nil
	})
	st := s.store
	if s.vault != nil {
		st = journal.WithCodec(st, s.vault)
	}
	_, err := workflow.RunInline(context.Background(), fl, string(run), workflow.Store(st), workflow.RunIDOf(run), workflow.Clock(s.clock))
	if charged == "" || errors.Is(err, errKeyService) { // it was never charged, or nobody could save it
		return
	}
	v := s.view(string(run))
	refused := errors.Is(err, workflow.ErrMisuse) && strings.Contains(err.Error(), "make each item a Call")
	if !refused || v.Status == journal.RunDone || len(v.Children) > 0 || len(v.Records) != 1 || s.bank.wasUndone(charged) {
		s.die("a Spawn that undoes a charge: %v; the run is %s with %d records and %d children", err, v.Status, len(v.Records), len(v.Children))
	}
	s.note("spawned refund", "")
}

// rotate turns encryption on, or replaces a key.
func (s *story) rotate() {
	if s.vault == nil {
		s.vault = newVault(rand.New(rand.NewPCG(s.r.Uint64(), 3)))
		s.note("encryption on", "")
		return
	}
	s.note("rotation", s.vault.rotate(s.r.IntN(2) == 0))
}

// stranger is a host that lacks the run's keys: it changes nothing.
func (s *story) stranger() {
	before := s.view(s.name)
	if s.vault == nil || before.Run == "" || before.InputCodec == journal.JSONCodec || before.Status.Stopped() {
		return
	}
	other := newVault(rand.New(rand.NewPCG(1, 1)))
	other.foreign()
	_, err := workflow.RunInline(
		context.Background(),
		s.body(),
		interactState{},
		workflow.Store(journal.WithCodec(s.store, other)),
		workflow.RunIDOf(workflow.RunID(s.name)),
		workflow.Clock(s.clock),
	)
	var missing *journal.MissingKeyError
	if errors.Is(err, journal.ErrLeaseLost) { // left running by a crash
		return
	}
	after := s.view(s.name)
	if !errors.As(err, &missing) || after.Status != before.Status && after.Status != journal.RunQueued || len(after.Records) != len(before.Records) {
		s.die("a host without the keys: %v; the run was %s and is %s", err, before.Status, after.Status)
	}
	s.note("stranger", missing.Need)
}

func (s *story) info(v journal.View, what journal.Payload) workflow.CodecInfo {
	return workflow.CodecInfo{Run: v.Run, RunKey: v.Key, Flow: v.Flow, Payload: what, Labels: v.Labels}
}

// open is the plain JSON of bytes a run saved.
func (s *story) open(v journal.View, what journal.Payload, codec string, b []byte) []byte {
	s.Helper()
	if codec == "" || codec == journal.JSONCodec {
		return b
	}
	var plain json.RawMessage
	if err := s.vault.codec.Unmarshal(context.Background(), s.info(v, what), b, &plain); err != nil {
		s.die("a payload of %s does not open: %v", v.Run, err)
	}
	return plain
}

// family are every child of a run, and theirs.
func (s *story) family(v journal.View) []string {
	var out []string
	for _, l := range v.Children {
		out = append(append(out, string(l.Run)), s.family(s.view(string(l.Run)))...)
	}
	return out
}
