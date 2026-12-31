package journaltest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// Harness makes the stores a conformance suite runs on.
type Harness struct {
	// New returns an empty store.
	New func(t *testing.T) journal.InlineStore
	// Reopen returns a second store over the same data, as another process
	// would open it after this one died. Nil for a store that forgets.
	Reopen func(t *testing.T, s journal.InlineStore) journal.InlineStore
	// Undo, when set, gives back all that a stopped run did, as package undo does:
	// this package may not import it. back is the undo of each action a story may
	// have used, by its name; an error of notCovered means that nothing was undone.
	// InteractSuite then ends orders with it.
	Undo func(ctx context.Context, s journal.InlineStore, run journal.RunID, back func(action, effect string) error) (notCovered bool, err error)
	// Hosted, when set, is how FlowSuite runs its flows on a host with workers.
	// New is not used then, and no other suite takes such a Harness.
	Hosted *Hosted
}

// suite is one case's setting: a store, a clock and a provider outside.
type suite struct {
	*testing.T
	h     Harness
	store journal.InlineStore
	clock *clock.Fake
	world *provider
}

// epoch is when every case starts.
var epoch = time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)

// suiteCase is one case of a suite.
type suiteCase struct {
	name string // stays as it is: scripts, and hosts that skip a case, know it
	run  func(s *suite)
}

// run runs each case in a setting of its own.
func (h Harness) run(t *testing.T, cases []suiteCase) {
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(h.newSuite(t, c.name)) })
	}
}

// grace is how long a pass of a case waits for a branch that is not in a call.
const grace = 200 * time.Millisecond

func (s *suite) options(run string, opts []workflow.InlineOption) []workflow.InlineOption {
	return append([]workflow.InlineOption{workflow.Store(s.store), workflow.Clock(s.clock), workflow.RunIDOf(workflow.RunID(run)), workflow.Grace(grace)}, opts...)
}

func inline[In, Out any](s *suite, fl workflow.Flow[In, Out], run string, in In, opts ...workflow.InlineOption) (Out, error) {
	s.Helper()
	return inlineUntil(context.Background(), s, fl, run, in, opts...)
}

// done runs a flow and fails the case unless it ends done.
func done[In, Out any](s *suite, fl workflow.Flow[In, Out], run string, in In, opts ...workflow.InlineOption) Out {
	s.Helper()
	out, err := inline(s, fl, run, in, opts...)
	if err != nil {
		s.Fatalf("run %s: %v", run, err)
	}
	return out
}

// stops runs a flow and fails the case unless it ends in status with an error
// that matches every one of is.
func stops[In, Out any](s *suite, fl workflow.Flow[In, Out], run string, in In, status workflow.RunStatus, is ...error) error {
	s.Helper()
	_, err := inline(s, fl, run, in)
	var re *workflow.RunError
	if !errors.As(err, &re) || re.Status != status {
		s.Fatalf("run %s: %v, want it %s", run, err, status)
	}
	for _, want := range is {
		if !errors.Is(err, want) {
			s.Fatalf("run %s: %v, want it to match %v", run, err, want)
		}
	}
	return err
}

func (s *suite) view(run string) journal.View {
	s.Helper()
	v, err := s.store.View(context.Background(), journal.RunID(run))
	if err != nil {
		s.Fatalf("view of %s: %v", run, err)
	}
	return v
}

// input is a run's input as plain JSON, whatever the store's codec.
func (s *suite) input(v journal.View) string {
	s.Helper()
	c := journal.CodecOf(s.store)
	if c == nil || c.Name() != v.InputCodec {
		return string(v.Input)
	}
	var plain json.RawMessage
	if err := c.Unmarshal(context.Background(), workflow.CodecInfo{
		Run:     v.Run,
		RunKey:  v.Key,
		Flow:    v.Flow,
		Payload: journal.PayloadInput,
		Labels:  v.Labels,
	}, v.Input, &plain); err != nil {
		s.Fatalf("the input of %s: %v", v.Run, err)
	}
	return string(plain)
}

// read is the ReadRun of a plan.
func (s *suite) read(run journal.RunID) (journal.View, error) {
	return s.store.View(context.Background(), run)
}

// dump is everything the store shows of a run, to compare before and after.
func (s *suite) dump(run string) string {
	s.Helper()
	b, err := json.Marshal(s.view(run))
	if err != nil {
		s.Fatal(err)
	}
	return string(b)
}

// record returns a current record of a run.
func (s *suite) record(run, key string) journal.Record {
	s.Helper()
	for _, r := range s.view(run).Records {
		if r.Key == key {
			return r
		}
	}
	s.Fatalf("run %s has no record %s", run, key)
	return journal.Record{}
}

// child returns the only child a record started.
func (s *suite) child(run, record string) string {
	s.Helper()
	var ids []string
	for _, c := range s.view(run).Children {
		if c.Record == record {
			ids = append(ids, string(c.Run))
		}
	}
	if len(ids) != 1 {
		s.Fatalf("%s of run %s has %d children, want 1", record, run, len(ids))
	}
	return ids[0]
}

func (s *suite) send(run, signal, payload string, delivery ...string) error {
	r := journal.Record{ID: signal, Output: []byte(payload), At: s.clock.Now()}
	if len(delivery) > 0 {
		r.DeliveryID = delivery[0]
	}
	if h := s.host(); h != nil && !strings.HasPrefix(signal, "~") { // the library's own, a child's end, no host takes from a sender
		return h.Deliver(context.Background(), workflow.RunRef{ID: workflow.RunID(run)}, workflow.Delivery{Signal: signal, Payload: r.Output, ID: r.DeliveryID})
	}
	return only(s.store.Deliver(context.Background(), journal.RunID(run), r))
}

func (s *suite) mustSend(run, signal, payload string, delivery ...string) {
	s.Helper()
	if err := s.send(run, signal, payload, delivery...); err != nil {
		s.Fatalf("send %s: %v", signal, err)
	}
}

// only drops the status changes a write answered.
func only(_ []journal.Change, err error) error { return err }

// reset is an operator's reset of a run.
func (s *suite) reset(run string, req journal.ResetRequest) error {
	if h := s.host(); h != nil {
		return h.Reset(context.Background(), workflow.RunRef{ID: workflow.RunID(run)}, req)
	}
	ctx, id := context.Background(), journal.RunID(run)
	b, err := s.store.Begin(ctx, journal.BeginRequest{Run: id, Operator: true, Now: s.clock.Now()})
	if err != nil {
		return err
	}
	req.Now = s.clock.Now()
	if p, err := journal.PlanReset(s.view(run), req, s.read); err == nil {
		req.Seen = p.Mark // nothing happens between the two, so no reset may be refused for it
	}
	if _, err := s.store.Reset(ctx, id, b.Lease, req); err != nil {
		return errors.Join(err, only(s.store.Settle(ctx, b.Lease, journal.Settlement{Run: id, Abandon: true})))
	}
	return nil
}

func (s *suite) mustReset(run string, req journal.ResetRequest) {
	s.Helper()
	if err := s.reset(run, req); err != nil {
		s.Fatalf("reset of %s from %s: %v", run, req.From, err)
	}
}

// resumeChanged is an operator who has each run below this one go on that stopped as
// changed, the lowest first: a run whose child goes on is due by itself.
func (s *suite) resumeChanged(run string) {
	s.Helper()
	for _, c := range s.view(run).Children {
		s.resumeChanged(string(c.Run))
		if v := s.view(string(c.Run)); v.Status == journal.RunChanged {
			s.resume(v)
		}
	}
}

// resume is an operator's resume of a stopped run, which no pass holds. A run whose
// attempt saved no call has nothing to go on over: it is reset from its body, as the
// refusal of a resume says.
func (s *suite) resume(v journal.View) {
	s.Helper()
	if len(v.Records) == 0 {
		s.mustReset(string(v.Run), journal.ResetRequest{From: journal.FromBody})
		return
	}
	ctx := context.Background()
	if h := s.host(); h != nil {
		if err := h.Resume(ctx, workflow.RunRef{ID: v.Run}); err != nil {
			s.Fatalf("resume of %s: %v", v.Run, err)
		}
		return
	}
	b, err := s.store.Begin(ctx, journal.BeginRequest{
		Run:     v.Run,
		Flow:    v.Flow,
		Version: v.Version,
		Input:   v.StartInput,
		InputFP: v.StartFP,
		Now:     s.clock.Now(),
		Resume:  true,
	})
	if err == nil {
		_, err = s.store.Settle(ctx, b.Lease, journal.Settlement{Run: v.Run, Abandon: true, Now: s.clock.Now()})
	}
	if err != nil {
		s.Fatalf("resume of %s: %v", v.Run, err)
	}
}

// cancel ends a run no pass holds.
func (s *suite) cancel(run string) {
	s.Helper()
	if h := s.host(); h != nil {
		if err := h.Cancel(context.Background(), workflow.RunRef{ID: workflow.RunID(run)}); err != nil {
			s.Fatalf("cancel of %s: %v", run, err)
		}
		return
	}
	ctx, id := context.Background(), journal.RunID(run)
	b, err := s.store.Begin(ctx, journal.BeginRequest{Run: id, Operator: true, Now: s.clock.Now()})
	if err == nil {
		_, err = s.store.Settle(ctx, b.Lease, journal.Settlement{Run: id, Status: journal.RunCancelled, Now: s.clock.Now()})
	}
	if err != nil {
		s.Fatalf("cancel of %s: %v", run, err)
	}
}

func (s *suite) equal(what string, got, want any) {
	s.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		s.Fatalf("%s: %v, want %v", what, got, want)
	}
}

// provider is the world outside: it remembers every request it got, and gives
// a repeated idempotency key its first answer, as payment providers do.
type provider struct {
	mu       sync.Mutex
	requests []string          // every call, "<name> <input>"
	keys     []string          // the key of each
	answers  map[string]string // by key
	effects  []string          // requests that really did something
	fail     map[string][]error
}

func newProvider() *provider {
	return &provider{answers: map[string]string{}, fail: map[string][]error{}}
}

// failNext makes the next calls of an action fail with these errors, before
// they do anything.
func (p *provider) failNext(name string, errs ...error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fail[name] = append(p.fail[name], errs...)
}

func (p *provider) call(ctx context.Context, name, in string, keyed bool) (string, error) {
	key, _ := workflow.CallKey(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	req := name + " " + in
	p.requests, p.keys = append(p.requests, req), append(p.keys, key)
	if errs := p.fail[name]; len(errs) > 0 {
		p.fail[name] = errs[1:]
		if errs[0] != nil {
			return "", errs[0]
		}
	}
	if keyed {
		if a, ok := p.answers[key]; ok {
			return a, nil
		}
	}
	p.effects = append(p.effects, req)
	answer := fmt.Sprintf("%s=%d", req, len(p.effects))
	if keyed {
		p.answers[key] = answer
	}
	return answer, nil
}

// count is how often a request had an effect.
func (p *provider) count(req string) int { return p.countIn(p.effects, req) }

// asked is how often a request was made.
func (p *provider) asked(req string) int { return p.countIn(p.requests, req) }

func (p *provider) countIn(list []string, req string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, r := range list {
		if r == req {
			n++
		}
	}
	return n
}

// keysOf are the keys a request was made under, in order.
func (p *provider) keysOf(req string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for i, r := range p.requests {
		if r == req {
			out = append(out, p.keys[i])
		}
	}
	return out
}

func (p *provider) distinctKeys(req string) int {
	k := p.keysOf(req)
	slices.Sort(k)
	return len(slices.Compact(k))
}

// action is an Action on the provider.
type action struct {
	p     *provider
	name  string
	keyed bool
}

func (a action) Name() string { return a.name }
func (a action) Keyed() bool  { return a.keyed }
func (a action) Run(ctx context.Context, in string) (string, error) {
	return a.p.call(ctx, a.name, in, a.keyed)
}

// keyed is an action that sends its CallKey; plain is one that does not.
func (s *suite) keyed(name string) action { return action{s.world, name, true} }
func (s *suite) plain(name string) action { return action{s.world, name, false} }

// do is workflow.Do on one of the suite's actions.
func do(ctx workflow.Ctx, id string, a action, in string, opts ...workflow.CallOption) (string, error) {
	return workflow.Do(ctx, id, a, in, opts...)
}

var errBoom = errors.New("boom")

func attempts(n int) workflow.CallOption {
	return workflow.Retry(workflow.RetryPolicy{Attempts: n, Initial: time.Second})
}
