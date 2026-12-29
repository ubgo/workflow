package workflowtest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"regexp"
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
// row, children reset alone. Where nobody knows whether a refund went through,
// an operator looks at the bank and answers with what the refusal offers; where
// a refund went through, a customer may pay another way and the operator keep
// the charge (suite_interact_kept.go). After every step it checks what must hold
// whatever happened:
//
//   - one key always names one request;
//   - no request has two live effects, unless an operator gave a new key to one
//     that stood;
//   - a compensation that is done undid the effect it names, in the run and in
//     every child: no refund is reported and never sent;
//   - a finished run, and a finished child, holds no effect that was undone;
//   - every signal is taken once, in the order it was sent, or still kept;
//   - no payload of an encrypted run is saved in the clear;
//   - every refusal is one the contract lists, and every run can be finished.
//
// Half of the refunds name the order and not the charge, so a refund of a new
// charge under the key of the old one would give nothing back.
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
			seed, _ = strconv.ParseUint(v, 10, 64)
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
	for _, k := range []string{"reset", "crash", "bad deploy", "deploy", "changed", "refund", "generation", "child reset", "refused reset", "next key", "keep compensated", "item named", "inside a child", "asked the bank", "from the refund", "stopped child", "given back", "rotation", "timed out call", "resets in a row", "refunded already", "refund by order", "a generation named", "spawned refund", "paid another way, kept", "paid another way, moved", "paid another way, in a child", "paid another way, and done"} {
		if rounds > 1000 && totals[k] == 0 {
			t.Errorf("no round had a %q, so nothing was proven about it", k)
		}
	}
	for _, k := range []string{"bare name over a refund", "run kept", "refunded again, kept", "refunded again, moved", "refunded again, in a child", "refunded again by charge", "refunded again by order"} { // one round in 100 to 500
		if rounds > 5000 && totals[k] == 0 {
			t.Errorf("no round had a %q, so nothing was proven about it", k)
		}
	}
}

// step is one line of a random flow.
type step struct {
	kind string // see bank.flow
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
	resets   int    // in a row, with no pass between
	vault    *vault // nil while payloads are JSON
	log      []string

	kept     *rand.Rand      // see suite_interact_kept.go
	proved   map[string]bool // the refunds that were seen done at the bank
	payments int             // made another way, when the flow last ran for one
}

func newStory(t *testing.T, h Harness, seed uint64) *story {
	s := &story{T: t, r: rand.New(rand.NewPCG(seed, 1)), h: h, store: h.New(t), clock: clock.NewFake(epoch), count: map[string]int{}, kept: newKept(seed), proved: map[string]bool{}}
	s.bank = &bank{r: rand.New(rand.NewPCG(seed, 2)), answers: map[string]string{}, asked: map[string]string{}, effects: map[string]string{}, undone: map[string]bool{}, extra: map[string]int{}, outside: newOutside(), chaos: true, price: 100, hasty: s.r.IntN(2) == 0}
	s.bank.stop = s.stopChild
	if s.r.IntN(2) == 0 {
		s.vault = newVault(rand.New(rand.NewPCG(seed, 3)))
	}
	s.versions = []program{s.program()}
	return s
}

func (s *story) program() program {
	p := program{rounds: 1 + s.r.IntN(3), carries: s.r.IntN(2) == 0, upgrades: s.r.IntN(4) == 0}
	kinds := []string{"charge", "charge", "branches", "call", "deep", "wide", "again", "cards", "booked", "chit", "hold", "payouts", "spawn", "impatient", "hurry", "stoppable", "wait", "price"}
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
	s.bank.calm()
	if s.vault != nil {
		s.vault.calm()
	}
	for range 80 {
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
			for _, c := range s.family(v) {
				s.sendTo(c)
			}
		}
	}
	s.die("the run cannot be finished: %+v", s.view(interactRun).Err)
}

// act is one random event.
func (s *story) act() {
	if s.failsAgain() {
		return
	}
	switch n := s.r.IntN(27); {
	case n >= 26:
		s.spawnedRefund()
	case n >= 25:
		s.rotate()
	case n >= 24:
		s.stranger()
	case n >= 22:
		s.halt()
	case n >= 20:
		if all := s.family(s.view(interactRun)); len(all) > 0 {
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
	held := s.view(interactRun).Status == journal.RunRunning // by a pass that died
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
		} else if f, ok := s.store.(interface{ Forget() }); ok { // the process that held the run is gone, and its holds with it
			f.Forget()
		}
	case errors.Is(err, workflow.ErrMisuse) && strings.Contains(err.Error(), "plain job"): // a body that failed before its first call
		s.note("job resumed", "")
	case errors.Is(err, errKeyService):
		s.note("given back", err.Error())
		if v := s.view(interactRun); v.Status == journal.RunRunning && !held && writes == 0 { // a process that dies gives nothing back
			s.die("a run given back is still held: %+v", v)
		}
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
	_, err := s.store.Deliver(context.Background(), interactRun, s.signal(interactRun, "n", fmt.Sprint(n), fmt.Sprintf("d%d", n)))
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
	_, err := s.store.Deliver(context.Background(), interactRun, s.signal(interactRun, "halt", `"asked"`, ""))
	if err == nil {
		s.note("halt", "")
	} else if !errors.Is(err, journal.ErrRunEnded) && !errors.Is(err, journal.ErrNotFound) {
		s.die("halt: %v", err)
	}
}

// stopChild forwards a stop to the child of this key: what a flow's action does.
func (s *story) stopChild(key, delivery string) error {
	for _, l := range s.view(interactRun).Children {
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
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "make each item a Call") || v.Status == journal.RunDone || len(v.Children) > 0 || len(v.Records) != 1 || s.bank.wasUndone(charged) {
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
	before := s.view(interactRun)
	if s.vault == nil || before.Run == "" || before.InputCodec == journal.JSONCodec || before.Status.Stopped() {
		return
	}
	other := newVault(rand.New(rand.NewPCG(1, 1)))
	other.foreign()
	_, err := workflow.RunInline(context.Background(), s.body(), interactState{}, workflow.Store(journal.WithCodec(s.store, other)), workflow.RunIDOf(interactRun), workflow.Clock(s.clock))
	var missing *journal.MissingKeyError
	if errors.Is(err, journal.ErrLeaseLost) { // left running by a crash
		return
	}
	after := s.view(interactRun)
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
	for _, r := range v.Records { // the reset that would make a charge in a Run again, while nobody knows whether it was undone
		if strings.HasPrefix(r.Compensates, "hold-") && r.Unknown() && s.r.IntN(2) == 0 {
			req.From = r.Compensates
		}
	}
	if s.r.IntN(5) == 0 {
		req.NextKey = []string{points[s.r.IntN(len(points))]}
		for _, r := range v.Records {
			if items := s.childrenOf(v, r); r.Key == req.NextKey[0] && r.Kind == journal.KindSpawn && len(items) > 0 {
				req.NextKey[0] += "/" + itemName(items[s.r.IntN(len(items))])
				s.count["item named"]++
			}
		}
	}
	for _, r := range v.Records { // a refund asked for once more, as another request
		if r.Compensates != "" && r.Request != "" && s.r.IntN(6) == 0 {
			req.From, req.NextKey = r.Key, []string{r.Key}
		}
	}
	for s.reset(v, req) && s.r.IntN(3) == 0 { // and again, before anything ran
		v = s.view(interactRun)
		req = journal.ResetRequest{From: journal.FromStart}
		for _, r := range v.Records {
			if r.Kind != journal.KindSignal && s.r.IntN(2) == 0 {
				req.From = r.Key
			}
		}
		if !slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.RunsOrWaits() }) {
			req.From = journal.FromBody
		}
	}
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

var leftStanding = regexp.MustCompile(`which stands or may, and nothing says it was given back|may still act, and what it does then no compensation gave back`)

var keptRun = regexp.MustCompile(`KeepCompensated names (\S+), a Run`)

var offer = regexp.MustCompile(`(?:from (\S+) )?with (?:NextKey\(([^)]*)\))?(?: and )?(?:KeepCompensated\(([^)]*)\))?`)

// offered are the requests a refusal writes out: the one for what was undone or
// is accepted, and the one that keeps what stands, empty when there is none.
func offered(refusal string) (made, stood journal.ResetRequest) {
	names := func(list string) (out []string) {
		for _, q := range strings.Split(list, ", ") {
			if q != "" {
				out = append(out, strings.Trim(q, `"`))
			}
		}
		return out
	}
	for i, m := range offer.FindAllStringSubmatch(refusal, 2) {
		req := journal.ResetRequest{From: m[1], NextKey: names(m[2]), KeepCompensated: names(m[3])}
		if i == 0 {
			made = req
		} else {
			stood = req
		}
	}
	return made, stood
}

// decide asks the plan first, as an operator does. Where nobody knows whether an
// effect was undone it looks at the bank, and answers with what the refusal
// offers: a new key for what was undone, the old one for what stands, or the
// compensation once more.
func (s *story) decide(v journal.View, req journal.ResetRequest, paid keptStory) journal.ResetRequest {
	first := req
	twice := map[string]bool{} // a Run that must run again although it stands, for another answer's sake
	for range 40 {
		req.Inline = true
		_, err := journal.PlanReset(v, req, s.read)
		if paid.unsay(err, &req) {
			continue
		}
		if err != nil && (strings.Contains(err.Error(), "KeepCompensated names") || strings.Contains(err.Error(), "by NextKey and by KeepCompensated")) && len(first.NextKey) > 0 {
			first.NextKey = nil // the key a random NextKey gave away took an effect with it
			req = first
			continue
		}
		if m := keptRun.FindStringSubmatch(fmt.Sprint(err)); m != nil && !twice[m[1]] {
			twice[m[1]] = true
			req.KeepCompensated = slices.DeleteFunc(slices.Clone(req.KeepCompensated), func(k string) bool { return k == m[1] })
			if len(req.KeepCompensated) == 0 {
				req.KeepCompensated = nil
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), "nobody knows whether") && !leftStanding.MatchString(err.Error()) {
			return req
		}
		if leftStanding.MatchString(err.Error()) { // a child an earlier attempt of which left an effect: the person accepts it, and the call makes a new child (design question 37)
			s.count["left standing"]++
		}
		if strings.Contains(err.Error(), "nobody knows whether") {
			s.count["asked the bank"]++
		}
		if _, again, ok := strings.Cut(err.Error(), "; or reset from "); ok && s.r.IntN(3) == 0 {
			from := strings.TrimSuffix(strings.Fields(again)[0], ",")
			s.count["from the refund"]++
			return journal.ResetRequest{From: from}
		}
		made, stood := offered(err.Error())
		if len(made.NextKey) == 0 {
			s.die("a refusal that offers no way on: %v", err)
		}
		// the first offer is the whole next request; what the bank says stands is
		// kept instead, by the names of the second
		was := req
		req.NextKey, req.KeepCompensated = nil, made.KeepCompensated
		for _, k := range made.NextKey {
			var asked, said []string
			for _, e := range stood.KeepCompensated {
				switch {
				case e != k && !strings.HasPrefix(e, k+"/"):
				case slices.Contains(was.KeepCompensated, e):
					said = append(said, e)
				default:
					asked = append(asked, e)
				}
			}
			stands := func(e string) bool { return !s.bank.wasUndone(s.answerAt(v, e)) }
			switch {
			case slices.Contains(was.NextKey, k): // said before
			case len(asked) > 0 && !slices.ContainsFunc(asked, func(e string) bool { return !stands(e) }):
				req.KeepCompensated = append(append(slices.Clone(req.KeepCompensated), said...), asked...)
				continue
			case len(asked) == 0 && !leftStanding.MatchString(err.Error()) && stands(k): // a Run that would run again: a later point keeps it, or it is made twice
				if later := s.following(v, k); later != "" && len(made.NextKey) == 1 && !twice[k] {
					s.count["run kept"]++
					req.From = later
					req.KeepCompensated = append(slices.Clone(req.KeepCompensated), k)
					continue
				}
			}
			req.NextKey = append(req.NextKey, k)
			if made.From != "" && s.before(v, k, req.From) {
				req.From = made.From
			}
		}
	}
	s.die("an operator who does what each refusal offers never gets a plan: %+v", req)
	return req
}

// following is the first call made after this one, "" when there is none.
func (s *story) following(v journal.View, call string) string {
	found := false
	for _, r := range v.Records {
		if found && r.Kind != journal.KindSignal {
			return r.Key
		}
		found = found || r.Key == call
	}
	return ""
}

// before reports whether a call was made before the reset point.
func (s *story) before(v journal.View, call, point string) bool {
	call, _, _ = strings.Cut(call, "/")
	for _, r := range v.Records {
		if r.Key == call || r.Key == point {
			return r.Key == call && call != point
		}
	}
	return false
}

// answerAt is what the effect a KeepCompensated names returned: "charge#0", or
// a path through children and their generations, "payouts#0/9f3a#2/charge#0" or
// "again#0/g1/part#0".
func (s *story) answerAt(v journal.View, path string) string {
	key, rest, inside := strings.Cut(path, "/")
	generation := 0
	if _, err := fmt.Sscanf(key+" ", "g%d ", &generation); err == nil && inside { // "g1/part#0"
		key, rest, inside = strings.Cut(rest, "/")
	}
	parts := s.stretches(v)
	var tries []journal.Stretch
	for _, p := range slices.Backward(v.Past) { // a call only an earlier attempt made, which the next one may make again
		if !p.Continued && p.Instance == v.Instance {
			tries = append(tries, p)
		}
	}
	parts = slices.Concat(parts[:1], tries, parts[1:]) // a name without a generation is of this one, in whichever attempt
	for _, g := range parts {
		if generation > 0 && g.Generation != generation {
			continue
		}
		for _, r := range g.Records {
			if r.Key != key {
				continue
			}
			if !inside {
				if r.Output != nil {
					return s.answer(v, r)
				}
				continue
			}
			item, deeper := "", rest
			if r.Kind == journal.KindSpawn {
				item, deeper, _ = strings.Cut(rest, "/")
			}
			at := v
			at.Children = g.Children
			for _, l := range s.childrenOf(at, r) {
				if item == "" || fits(l, item) {
					if a := s.answerAt(s.view(string(l.Run)), deeper); a != "" {
						return a
					}
				}
			}
		}
	}
	return ""
}

func (s *story) stretches(v journal.View) []journal.Stretch {
	out := []journal.Stretch{{Generation: v.Generation, Records: v.Records, Children: v.Children}}
	for _, p := range v.Past {
		if p.Continued {
			out = append(out, p)
		}
	}
	return out
}

// itemName is a Spawn item as an operator types it, with a short hash.
func itemName(l journal.ChildLink) string {
	hash, k, _ := strings.Cut(l.Identity[strings.LastIndex(l.Identity, "/")+1:], "#")
	return hash[:8] + "#" + k
}

func fits(l journal.ChildLink, item string) bool {
	hash, k, _ := strings.Cut(item, "#")
	h, n, _ := strings.Cut(l.Identity[strings.LastIndex(l.Identity, "/")+1:], "#")
	return strings.HasPrefix(h, hash) && n == k
}

func (s *story) reset(v journal.View, req journal.ResetRequest) bool {
	paid := s.paysAgain(v, &req)
	req = s.decide(v, req, paid)
	ctx := context.Background()
	b, berr := s.store.Begin(ctx, journal.BeginRequest{Run: v.Run, Operator: true, Now: s.clock.Now()})
	if berr != nil {
		if errors.Is(berr, journal.ErrLeaseLost) { // left running by a crash, on a store that cannot tell
			return false
		}
		s.die("an operator's lease: %v", berr)
	}
	before := fmt.Sprint(v.Attempt, v.Status, len(v.Records))
	req.Now, req.Inline = s.clock.Now(), true
	_, err := s.store.Reset(ctx, v.Run, b.Lease, req)
	if err != nil {
		if _, serr := s.store.Settle(ctx, b.Lease, journal.Settlement{Run: v.Run, Abandon: true}); serr != nil {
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
	s.paid(v, req, paid)
	if req.DropSignals {
		s.dropped = true
	}
	if s.resets++; s.resets == 2 {
		s.count["resets in a row"]++
	}
	if len(req.KeepCompensated) > 0 {
		s.count["keep compensated"]++
	}
	for _, l := range v.Children { // the parent's answer about the child says nothing about the card it gave back itself
		if c := s.view(string(l.Run)); c.Flow == "interact-cards" && slices.Contains(req.KeepCompensated, l.Record) && slices.ContainsFunc(c.Records, func(r journal.Record) bool { return r.Compensates != "" && r.Status == journal.StatusDone }) {
			s.count["bare name over a refund"]++
		}
	}
	for _, k := range append(slices.Clone(req.NextKey), req.KeepCompensated...) {
		if strings.Contains(k, "/") {
			s.count["inside a child"]++
		}
		if strings.Contains(k, "/g1/") {
			s.count["a generation named"]++
		}
	}
	for _, k := range req.NextKey {
		s.count["next key"]++
		key, item, _ := strings.Cut(k, "/")
		for _, r := range callsNamed(v, key) {
			if r.Kind == journal.KindDo {
				s.bank.allow(r.Request)
			}
			for _, l := range s.childrenOf(v, r) {
				if item == "" || fits(l, item) {
					s.allowIn(s.view(string(l.Run)))
				}
			}
		}
	}
	return true
}

// callsNamed is the call an operator names: of the run's current attempt, or,
// when that one has not made it, of the newest attempt of its generation that did.
func callsNamed(v journal.View, key string) []journal.Record {
	named := func(r journal.Record) bool { return r.Key == key }
	if i := slices.IndexFunc(v.Records, named); i >= 0 {
		return v.Records[i : i+1]
	}
	for _, p := range slices.Backward(v.Past) {
		if i := slices.IndexFunc(p.Records, named); i >= 0 && p.Instance == v.Instance {
			return p.Records[i : i+1]
		}
	}
	return nil
}

// allowIn notes that every request in a child, and in its own children, gets a
// new key.
func (s *story) allowIn(v journal.View) {
	seen := map[string]bool{}
	for _, i := range append([]string{v.Instance, v.FirstInstance}, instances(v)...) {
		if !seen[i] {
			seen[i] = true
			s.bank.allow(i + "/")
		}
	}
	links := slices.Clone(v.Children)
	for _, p := range v.Past {
		links = append(links, p.Children...)
	}
	for _, l := range links {
		if c := s.view(string(l.Run)); !seen[string(l.Run)] {
			seen[string(l.Run)] = true
			s.allowIn(c)
		}
	}
}

func instances(v journal.View) []string {
	var out []string
	for _, p := range v.Past {
		out = append(out, p.Instance)
	}
	return out
}

// childrenOf are the children of a call. A process that died right after it
// saved the call never linked it to each child it is about to take up again:
// those are found under the attempt that started it.
func (s *story) childrenOf(v journal.View, r journal.Record) []journal.ChildLink {
	var out []journal.ChildLink
	seen := map[journal.RunID]bool{}
	add := func(l journal.ChildLink) {
		if !seen[l.Run] {
			seen[l.Run] = true
			out = append(out, l)
		}
	}
	for _, l := range v.Children {
		if l.Record == r.Key {
			add(l)
		}
	}
	for _, p := range slices.Backward(v.Past) {
		for _, l := range p.Children {
			id, _, _ := strings.Cut(l.Record, "#")
			if r.Request != "" && l.Identity == r.Request || r.Kind == journal.KindSpawn && id == r.ID && p.Instance == v.Instance {
				add(l)
			}
		}
	}
	return out
}

// answer is what a call returned.
func (s *story) answer(v journal.View, r journal.Record) string {
	return strings.Trim(string(s.open(v, journal.PayloadOutput, r.OutputCodec(), r.Output)), `"`)
}

func (s *story) childReset() {
	v := s.view(interactRun)
	if len(v.Children) == 0 {
		return
	}
	all := s.family(v)
	c := s.view(all[s.r.IntN(len(all))])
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
		if n > 1+s.bank.extra[req] && !strings.HasPrefix(req, "hold ") { // a Run that runs again is another effect
			s.die("%q has %d live effects, and an operator gave it a new key %d times", req, n, s.bank.extra[req])
		}
	}
	s.count["refund"] += len(s.bank.undone)
	s.count["refunded already"] += s.bank.said
	s.count["refund by order"] += s.bank.byOrder
	for k, n := range s.bank.outside.told {
		s.count[k] = n
	}
	s.undid(s.view(interactRun), map[string]bool{})
}

// sealed holds a record of an encrypted run to its codec: no payload of it
// is saved in the clear. The end of a child that the journal delivers is the
// journal's own JSON around the child's saved bytes, so each child's output is
// held to the codec it names; its error text is saved in plain by design
// (design 4.6), and the base64 of sealed bytes may spell anything.
func (s *story) sealed(v journal.View, r journal.Record) {
	s.Helper()
	clear := func(b []byte, codec string) bool {
		return bytes.Contains(b, []byte("round")) && codec != journal.JSONCodec
	}
	if _, ok := journal.AddressOf(strings.TrimPrefix(r.Key, "~in/")); ok || isEnd(r.ID) {
		var g journal.GroupEnd
		var e journal.ChildEnd
		ends := []journal.ChildEnd{}
		if json.Unmarshal(r.Output, &g) == nil && g.Children != nil {
			ends = g.Children
		} else if json.Unmarshal(r.Output, &e) == nil {
			ends = []journal.ChildEnd{e}
		} else {
			s.die("%s of %s is not a child's end: %q", r.Key, v.Run, r.Output)
		}
		for _, e := range ends {
			if clear(e.Out, e.Codec) {
				s.die("%s of %s holds the output of child %s in the clear", r.Key, v.Run, e.Ref.ID)
			}
		}
		return
	}
	if clear(r.Output, cmp.Or(r.OutCodec, r.Codec)) || clear(v.Inputs[r.Key], r.Codec) { // a record that names no codec counts as sealed by none
		s.die("%s of %s is saved in the clear", r.Key, v.Run)
	}
}

func isEnd(id string) bool {
	_, ok := journal.AddressOf(id)
	return ok
}

// undid holds every finished compensation of a run and its children to the
// bank: what it says it undid is undone (the bank is locked).
func (s *story) undid(v journal.View, seen map[string]bool) {
	s.Helper()
	for _, r := range v.Records {
		if s.vault != nil {
			s.sealed(v, r)
		}
		if r.ID == "hurry" && r.Status == journal.StatusFailed && r.Err.End == nil {
			s.count["timed out call"]++
		}
		if r.Compensates == "" || r.Status != journal.StatusDone {
			continue
		}
		for _, e := range v.Records {
			if e.Key != r.Compensates {
				continue
			}
			for _, id := range strings.Split(s.answer(v, e), "+") {
				if !s.refundSent(v, r, id) {
					s.die("%s of %s is done and says it undid %s, whose effect %s stands: its refund was never sent", r.Key, v.Run, e.Key, id)
				}
			}
		}
	}
	for _, l := range v.Children {
		if !seen[string(l.Run)] {
			seen[string(l.Run)] = true
			s.undid(s.view(string(l.Run)), seen)
		}
	}
}

// stands is what holds of a run that ended done, and of its children that did:
// each effect it has stands, but for those it says it undid.
func (s *story) stands(v journal.View) {
	s.Helper()
	for _, g := range s.stretches(v) {
		undone := map[string]bool{}
		for _, r := range g.Records {
			// the first generation of again goes on when nobody knows about its refund
			if r.Compensates != "" && (r.Status == journal.StatusDone || r.Unknown() && v.Flow == "interact-again" && g.Generation == 1) {
				undone[r.Compensates] = true
			}
		}
		for _, r := range g.Records {
			if (r.Kind == journal.KindDo || strings.HasPrefix(r.ID, "hold-")) && r.Status == journal.StatusDone && r.Compensates == "" && r.ID != "forward" && !undone[r.Key] && s.bank.wasUndone(s.answer(v, r)) {
				s.die("%s ended done and holds %s (generation %d), whose effect %s was undone", v.Run, r.Key, g.Generation, s.answer(v, r))
			}
			if r.Kind == journal.KindDo && r.Status == journal.StatusDone && r.Compensates == "" && !undone[r.Key] {
				s.paidOnce(v, r)
			}
		}
		for _, l := range g.Children {
			if c := s.view(string(l.Run)); c.Status == journal.RunDone && !undone[l.Record] {
				s.stands(c)
			}
		}
	}
}

// finished is what holds of a run that ended done.
func (s *story) finished(v journal.View) {
	s.Helper()
	s.stands(v)
	for _, r := range v.Records {
		if r.ID != "forward" || r.Status != journal.StatusDone {
			continue
		}
		for _, l := range v.Children {
			if c := s.view(string(l.Run)); l.Record == "stoppable"+strings.TrimPrefix(r.Key, r.ID) {
				s.count["stopped child"]++
				if !c.Status.Ended() {
					s.die("the run ended before the child it stopped, which is %s", c.Status)
				}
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
	if err := json.Unmarshal(s.open(v, journal.PayloadOutput, v.OutputCodec, v.Output), &st); err != nil {
		s.die("output: %v", err)
	}
	if !slices.IsSorted(st.Seen) || len(slices.Compact(slices.Clone(st.Seen))) != len(st.Seen) {
		s.die("signals taken out of order or twice: %v", st.Seen)
	}
	kept := slices.Clone(st.Seen)
	for _, r := range v.Untaken() {
		var n int
		if r.ID == "n" && json.Unmarshal(s.open(v, journal.PayloadSignal, r.OutputCodec(), r.Output), &n) == nil {
			kept = append(kept, n)
		}
	}
	if !s.dropped && len(kept) != s.sent {
		s.die("%d signals sent, %d taken or kept: %v", s.sent, len(kept), kept)
	}
}
