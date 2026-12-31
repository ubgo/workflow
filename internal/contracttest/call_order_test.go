package contracttest

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

// judged is the journal of a host whose lease ran out while the pass prepared.
type judged struct {
	*journal.MemoryJournal
	judge func() bool
	calls []string
}

func (j *judged) JudgeLease() bool {
	j.calls = append(j.calls, "lease")
	return j.judge()
}

func (j *judged) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	j.calls = append(j.calls, "snapshot")
	return j.MemoryJournal.Snapshot(ctx, run)
}

// The pass asks its host about the lease once, after everything it reads and
// last before the body. A lease that is over, or a host that panics there, begins
// no body.
func TestTheLeaseIsJudgedLastBeforeTheBody(t *testing.T) {
	over := errors.New("the lease is over")
	for _, c := range []struct {
		name  string
		judge func(stop context.CancelCauseFunc) bool
		began bool
	}{
		{"held", func(context.CancelCauseFunc) bool { return true }, true},
		{"over", func(stop context.CancelCauseFunc) bool { stop(over); return false }, false},
		{"a panic", func(context.CancelCauseFunc) bool { panic("no clock") }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, stop := context.WithCancelCause(bg)
			defer stop(nil)
			st := &judged{MemoryJournal: journal.NewMemoryJournal(), judge: func() bool { return c.judge(stop) }}
			bodies := 0
			fl := workflow.Define("judged", func(workflow.Ctx, int) (int, error) { bodies++; return 1, nil })
			b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "judged", Version: 1, Input: []byte("0"), KeyHash: "sha256"})
			if err != nil {
				t.Fatal(err)
			}
			b.Count = 1 // as a run that saved something: the pass reads its history
			res := fl.Pass(ctx, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b})
			if res.Began != c.began || (bodies == 1) != c.began || (res.End == journal.PassLost) == c.began {
				t.Errorf("began %v, %d bodies, the pass ended %s (%v); want a body: %v", res.Began, bodies, res.End, res.Err, c.began)
			}
			if len(st.calls) != 2 || st.calls[0] != "snapshot" || st.calls[1] != "lease" {
				t.Errorf("the pass asked %v, want the snapshot, then the lease", st.calls)
			}
		})
	}
}

// askedLease is the journal of a host that answers the questions about its lease in
// order, and yes after the last.
type askedLease struct {
	*journal.MemoryJournal
	held  []func() bool
	saved []journal.Status
}

func (j *askedLease) JudgeLease() bool {
	if len(j.held) == 0 {
		return true
	}
	f := j.held[0]
	j.held = j.held[1:]
	return f()
}

func (j *askedLease) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	for _, r := range recs {
		j.saved = append(j.saved, r.Status)
	}
	return j.MemoryJournal.Put(ctx, run, l, recs...)
}

// After the save that an action runs, the host is asked once, and that one answer
// decides: a no, or a panic of the host, runs no action, though the host would say
// yes a moment later. Only a no takes the save back: once host code panicked, the
// pass saves nothing more.
func TestTheLeaseIsAskedOnceAfterTheSave(t *testing.T) {
	yes, no := func() bool { return true }, func() bool { return false }
	for _, c := range []struct {
		name  string
		last  func() bool
		saved []journal.Status
	}{
		{"over", no, []journal.Status{journal.StatusRunning, journal.StatusRetry}},
		{"a panic", func() bool { panic("no clock") }, []journal.Status{journal.StatusRunning}},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := &askedLease{MemoryJournal: journal.NewMemoryJournal(), held: []func() bool{yes, yes, c.last}} // before the body, before the save, after it
			ran := 0
			fl := workflow.Define("asked", func(ctx workflow.Ctx, _ int) (int, error) {
				return workflow.Run(ctx, "charge", func(context.Context) (int, error) { ran++; return 1, nil })
			})
			b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "asked", Version: 1, Input: []byte("0"), KeyHash: "sha256"})
			if err != nil {
				t.Fatal(err)
			}
			res := fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b})
			if ran != 0 || res.End != journal.PassLost || !slices.Equal(st.saved, c.saved) {
				t.Errorf("the action ran %d times, the pass ended %s (%v), and it saved %v; want 0, lost and %v", ran, res.End, res.Err, st.saved, c.saved)
			}
		})
	}
}

// steps writes down every piece of host and author code a pass runs, in order,
// and lets a case fail or stop the pass at one of them ("put 2" is the second
// put).
type steps struct {
	mu     sync.Mutex
	log    []string
	seen   map[string]int
	at     faults
	cancel context.CancelCauseFunc
	beside bool            // the calls are made on a goroutine the pass did not start
	ctx    context.Context // the Before's
}

// faults is what happens at a step, by its name.
type faults map[string]func(*steps) error

var errStep = errors.New("down")

func (s *steps) step(kind, more string) error {
	s.mu.Lock()
	s.seen[kind]++
	s.log = append(s.log, strings.TrimSpace(kind+" "+more))
	f := s.at[fmt.Sprint(kind, " ", s.seen[kind])]
	s.mu.Unlock()
	if f == nil {
		return nil
	}
	return f(s)
}

type stepJournal struct {
	journal.Journal
	s *steps
}

func (j stepJournal) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	if err := j.s.step("read", ""); err != nil {
		return journal.Snapshot{}, err
	}
	return j.Journal.Snapshot(ctx, run)
}

func (j stepJournal) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	if err := j.s.step("put", string(recs[0].Status)); err != nil {
		return err
	}
	return j.Journal.Put(ctx, run, l, recs...)
}

type stepCodec struct {
	workflow.Codec
	s *steps
}

func (stepCodec) Name() string      { return "steps" }
func (stepCodec) KeyHashID() string { return "k" }

func (c stepCodec) KeyHash(_ context.Context, _ string, b []byte) ([]byte, error) {
	h := sha256.Sum256(b)
	return h[:], c.s.step("hash", "")
}

func (c stepCodec) Marshal(ctx context.Context, i workflow.CodecInfo, v any) ([]byte, error) {
	if err := c.s.step("seal", strings.TrimSpace(i.Key+" "+string(i.Payload))); err != nil {
		return nil, err
	}
	return c.Codec.Marshal(ctx, i, v)
}

type stepStarter struct{ s *steps }

func (h stepStarter) StartChildren(context.Context, journal.SpawnRequest) error {
	return h.s.step("start", "")
}

func (h stepStarter) CancelChild(context.Context, journal.ChildRef, journal.Address) error {
	return h.s.step("cancel", "")
}

// on runs the body's calls on its own goroutine, or beside it.
func (s *steps) on(fn func() error) error {
	if !s.beside {
		return fn()
	}
	done := make(chan error, 1)
	go func() { done <- fn() }()
	return <-done
}

// The order of a call's checks and saves is its correctness: what is saved
// before the action, what is asked before a save, and which of two ends wins.
// Each case is one pass with the whole order written out.
func TestTheOrderOfACall(t *testing.T) {
	down := func(*steps) error { return errStep }
	bug := func(*steps) error { panic("key service") }
	stopping := func(*steps) error { return journal.ErrStopping }
	startInHook := func(s *steps) error { _, err := order.Start(s.ctx, newHost(), 1); return err }
	stop := func(s *steps) error { s.cancel(workflow.ErrCancelled); return nil }
	stopAndFail := func(s *steps) error { _ = stop(s); return errStep }
	kid := workflow.Define("kid", func(workflow.Ctx, string) (string, error) { return "", nil })
	do := func(s *steps) func(workflow.Ctx) error {
		return func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "pay", keyedAct("pay", func(context.Context, string) (string, error) { return "ok", s.step("action", "") }), "x",
				workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Hour}))
			return err
		}
	}
	spawn := func(*steps) func(workflow.Ctx) error {
		return func(ctx workflow.Ctx) error {
			_, err := workflow.Spawn(ctx, "kids", kid, []string{"a", "b"})
			return err
		}
	}
	spawnNothing := func(*steps) func(workflow.Ctx) error {
		return func(ctx workflow.Ctx) error {
			_, err := workflow.Spawn(ctx, "kids", workflow.Flow[string, string]{}, []string{"a"})
			return err
		}
	}
	spawnPay := func(*steps) func(workflow.Ctx) error {
		return func(ctx workflow.Ctx) error {
			_, err := workflow.Spawn(ctx, "pay", kid, []string{"a"})
			return err
		}
	}
	next := func(*steps) func(workflow.Ctx) error {
		return func(ctx workflow.Ctx) error { return workflow.Ref[string, string]("f").ContinueAsNew(ctx, "y") }
	}
	owed := func(r *journal.PassRequest) { // an earlier attempt gave something back
		r.Begun.Owed = []journal.OwedCall{{Key: "refund#0", Request: "refund 90", Attempt: 1}}
	}
	nothing := func(*steps) func(workflow.Ctx) error { return func(workflow.Ctx) error { return nil } }
	wrongID := func(s *steps) func(workflow.Ctx) error {
		return func(ctx workflow.Ctx) error {
			s.cancel(workflow.ErrCancelled)
			_, err := workflow.Run(ctx, "not an id", func(context.Context) (int, error) { return 0, nil })
			return err
		}
	}
	afterKey := func(calls func(*steps) func(workflow.Ctx) error) func(*steps) func(workflow.Ctx) error {
		return func(s *steps) func(workflow.Ctx) error {
			return func(ctx workflow.Ctx) error {
				workflow.CallKey(ctx) // the body is a job's one call now
				return calls(s)(ctx)
			}
		}
	}
	for _, c := range []struct {
		name   string
		calls  func(*steps) func(workflow.Ctx) error
		first  func(*steps) func(workflow.Ctx) error // of the pass before, when they are others
		at     faults
		beside bool
		before faults // of a pass before this one
		req    func(*journal.PassRequest)
		log    string
		end    journal.PassEnd
		err    string // the call's error, else the pass's
	}{
		{
			name:  "done",
			calls: do,
			log:   "hash, hash, seal pay#0 input, before, clock, put running, action, seal pay#0 output, clock, after <nil>, put done, seal output",
			end:   "done",
			err:   "<nil>",
		},
		{name: "failed, and due again", calls: do, at: faults{"action 1": down},
			log: "hash, hash, seal pay#0 input, before, clock, put running, action, clock, after down, put retry", end: "waiting", err: "<nil>"},
		{name: "made again", calls: do, before: faults{"action 1": down},
			log: "read, hash, clock, before, clock, put running, action, seal pay#0 output, clock, after <nil>, put done, seal output", end: "done", err: "<nil>"},
		{name: "stopped before the try begins", calls: do, beside: true, before: faults{"action 1": down}, at: faults{"clock 1": stop},
			log: "read, hash, clock", end: "cancelled", err: "workflow: the pass was stopped: workflow: run cancelled"},
		{
			name:  "stopped in the Before",
			calls: do,
			at:    faults{"before 1": stop},
			log:   "hash, hash, seal pay#0 input, before, after workflow: the pass was stopped: workflow: run cancelled",
			end:   "cancelled",
			err:   "workflow: the pass was stopped: workflow: run cancelled",
		},
		{
			name:  "host code panics in the Before",
			calls: do,
			at:    faults{"before 1": startInHook, "hash 3": bug},
			log:   "hash, hash, seal pay#0 input, before, hash, after workflow: host code panicked in the codec's KeyHash: key service",
			end:   "lost",
			err:   "workflow: host code panicked in the codec's KeyHash: key service",
		},
		{
			name:   "no clock for the start",
			calls:  do,
			beside: true,
			at:     faults{"clock 1": down},
			log:    "hash, hash, seal pay#0 input, before, clock, after workflow: the store failed during the pass: reading the clock: down",
			end:    "lost",
			err:    "workflow: the store failed during the pass: reading the clock: down",
		},
		{
			name:   "not saved as running",
			calls:  do,
			beside: true,
			at:     faults{"put 1": down},
			log:    "hash, hash, seal pay#0 input, before, clock, put running, after workflow: the store failed during the pass: down",
			end:    "lost",
			err:    "workflow: the store failed during the pass: down",
		},
		{
			name:   "failed, and no clock",
			calls:  do,
			beside: true,
			at:     faults{"action 1": down, "clock 2": down},
			log:    "hash, hash, seal pay#0 input, before, clock, put running, action, clock, after down",
			end:    "lost",
			err:    "workflow: the store failed during the pass: reading the clock: down",
		},
		{
			name:  "failed, and stopped in the After",
			calls: do,
			at:    faults{"action 1": down, "after 1": stop},
			log:   "hash, hash, seal pay#0 input, before, clock, put running, action, clock, after down",
			end:   "cancelled",
			err:   "workflow: the pass was stopped: workflow: run cancelled",
		},
		{
			name:  "no result kept",
			calls: do,
			at:    faults{"seal 2": down},
			log:   "hash, hash, seal pay#0 input, before, clock, put running, action, seal pay#0 output, clock, after the work ran and its result could not be sealed: codec steps: down, put retry",
			end:   "waiting",
			err:   "<nil>",
		},
		{
			name:   "no clock for the end",
			calls:  do,
			beside: true,
			at:     faults{"clock 2": down},
			log:    "hash, hash, seal pay#0 input, before, clock, put running, action, seal pay#0 output, clock, after workflow: the store failed during the pass: reading the clock: down",
			end:    "lost",
			err:    "workflow: the store failed during the pass: reading the clock: down",
		},
		{
			name:   "not saved as done",
			calls:  do,
			beside: true,
			at:     faults{"put 2": down},
			log:    "hash, hash, seal pay#0 input, before, clock, put running, action, seal pay#0 output, clock, after <nil>, put done",
			end:    "lost",
			err:    "workflow: the store failed during the pass: down",
		},
		{name: "the input is not hashed", calls: do, at: faults{"hash 1": down},
			log: "hash, clock, put retry", end: "waiting", err: "<nil>"},
		{name: "stopped while the input is hashed", calls: do, at: faults{"hash 1": stopAndFail},
			log: "hash", end: "cancelled", err: "workflow: the pass was stopped: workflow: run cancelled"},
		{name: "another call in place of one not hashed", calls: spawnPay, first: do, before: faults{"hash 1": down}, at: faults{"hash 1": down},
			log: "read", end: "changed", err: "pay#0"},
		{
			name:   "a call after the body was one",
			calls:  afterKey(do),
			beside: true,
			log:    "",
			end:    "failed",
			err:    "workflow: misuse: do pay after the body called CallKey outside a call: that belongs to a plain job; make it inside a Do or Run",
		},
		{name: "a wrong call of a stopped pass", calls: wrongID,
			log: "", end: "cancelled", err: "workflow: the pass was stopped: workflow: run cancelled"},
		{name: "stopped while the output is sealed", calls: nothing, at: faults{"seal 1": stopAndFail},
			log: "seal output", end: "cancelled", err: "workflow: the pass was stopped: workflow: run cancelled"},
		{
			name:  "stopped while it parks",
			calls: do,
			at:    faults{"action 1": down, "put 2": stop},
			log:   "hash, hash, seal pay#0 input, before, clock, put running, action, clock, after down, put retry",
			end:   "cancelled",
			err:   "workflow: the pass was stopped: workflow: run cancelled",
		},
		{name: "the next generation without a saved call", calls: next, first: do, before: faults{},
			log: "read, hash, seal input", end: "changed", err: "saved call pay#0 was not reached"},
		{name: "an end that forgets what is owed", calls: nothing, req: owed,
			log: "", end: "changed", err: "refund#0 of attempt 1 gave back something"},
		{name: "a group in place of what is owed", calls: spawn, req: owed,
			log: "hash, hash, clock, hash, hash", end: "changed", err: "kids#0 now asks for something else"},
		{name: "a group", calls: spawn,
			log: "hash, hash, clock, hash, hash, put running, start, read, clock, seal kids#0 output, put done, seal output", end: "done", err: "<nil>"},
		{name: "a group of no flow", calls: spawnNothing,
			log: "", end: "failed", err: "workflow: misuse: a Flow that was never defined (its zero value): make it with Define or Ref"},
		{
			name:   "a group after the body was one call",
			calls:  afterKey(spawn),
			beside: true,
			log:    "",
			end:    "failed",
			err:    "workflow: misuse: spawn kids after the body called CallKey outside a call: that belongs to a plain job; make it inside a Do or Run",
		},
		{name: "a group and no clock", calls: spawn, beside: true, at: faults{"clock 1": down},
			log: "hash, hash, clock", end: "lost", err: "workflow: the store failed during the pass: reading the clock: down"},
		{name: "a group whose items have no name", calls: spawn, at: faults{"hash 3": down},
			log: "hash, hash, clock, hash, clock, put failed", end: "failed", err: "kids#0: nothing was sent: workflow: hash key \"k\": down"},
		{name: "a saved group whose items have no name", calls: spawn, before: faults{"start 1": down}, at: faults{"hash 2": down},
			log: "read, hash, hash", end: "failed", err: "workflow: hash key \"k\": down"},
		{name: "a group not saved", calls: spawn, beside: true, at: faults{"put 1": down},
			log: "hash, hash, clock, hash, hash, put running", end: "lost", err: "workflow: the store failed during the pass: down"},
		{name: "a replay of a group not started", calls: spawn, before: faults{"start 1": down}, req: func(r *journal.PassRequest) { r.Replay = true },
			log: "read, hash, hash, hash", end: "waiting", err: "<nil>"},
		{name: "a group whose child still stops", calls: spawn, at: faults{"start 1": stopping},
			log: "hash, hash, clock, hash, hash, put running, start", end: "waiting", err: "<nil>"},
		{name: "a group not started", calls: spawn, beside: true, at: faults{"start 1": down},
			log: "hash, hash, clock, hash, hash, put running, start", end: "lost", err: "workflow: the store failed during the pass: spawn kids#0: down"},
		{name: "a group whose signals are not read", calls: spawn, at: faults{"read 1": down},
			log: "hash, hash, clock, hash, hash, put running, start, read", end: "lost", err: "workflow: the store failed during the pass: down"},
		{
			name:   "a group and no clock for its end",
			calls:  spawn,
			beside: true,
			at:     faults{"clock 2": down},
			log:    "hash, hash, clock, hash, hash, put running, start, read, clock",
			end:    "lost",
			err:    "workflow: the store failed during the pass: reading the clock: down",
		},
		{name: "a group whose end is not sealed", calls: spawn, at: faults{"seal 1": down},
			log: "hash, hash, clock, hash, hash, put running, start, read, clock, seal kids#0 output", end: "failed", err: "codec steps: down"},
		{
			name:   "a group not saved as done",
			calls:  spawn,
			beside: true,
			at:     faults{"put 2": down},
			log:    "hash, hash, clock, hash, hash, put running, start, read, clock, seal kids#0 output, put done",
			end:    "lost",
			err:    "workflow: the store failed during the pass: down",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(bg)
			defer cancel(nil)
			st := journal.NewMemoryJournal()
			now := time.Unix(1000, 0)
			b, err := st.Begin(ctx, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"x"`), Now: now})
			if err != nil {
				t.Fatal(err)
			}
			var got error
			pass := func(s *steps, calls func(*steps) func(workflow.Ctx) error, at faults, change func(*journal.PassRequest)) journal.PassResult {
				s.seen, s.at, s.cancel = map[string]int{}, at, cancel
				fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
					got = s.on(func() error { return calls(s)(ctx) })
					return "out", got
				})
				req := journal.PassRequest{
					Run:     "r",
					Lease:   b.Lease,
					Journal: stepJournal{st, s},
					Begun:   b,
					Now:     now,
					Codec:   stepCodec{codec.JSON(), s},
					Starter: stepStarter{s},
					Clock:   func(context.Context) (time.Time, error) { return now, s.step("clock", "") },
					Hooks: []journal.Hooks{{
						Before: func(ctx context.Context, _ workflow.CallInfo) context.Context {
							s.ctx = ctx
							_ = s.step("before", "")
							return ctx
						},
						After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) {
							_ = s.step("after", fmt.Sprint(r.Err))
						}}},
				}
				if change != nil {
					change(&req)
				}
				return fl.Pass(ctx, req)
			}
			if c.before != nil {
				if c.first == nil {
					c.first = c.calls
				}
				pass(&steps{}, c.first, c.before, nil)
				b.Count, now = 1, now.Add(2*time.Hour)
			}
			s := &steps{beside: c.beside}
			got = nil
			res := pass(s, c.calls, c.at, c.req)
			if got == nil {
				got = res.Err
			}
			if log := strings.Join(s.log, ", "); log != c.log || res.End != c.end || !strings.Contains(fmt.Sprint(got), c.err) {
				t.Errorf("%s\nended %s: %v\nwant\n%s\nended %s: %s", log, res.End, got, c.log, c.end, c.err)
			}
		})
	}
}

// sentStarter keeps the children it was asked to start.
type sentStarter struct {
	stepStarter
	items []journal.SpawnItem
}

func (h *sentStarter) StartChildren(_ context.Context, r journal.SpawnRequest) error {
	h.items = r.Items
	return nil
}

// A child that is owed (an attempt before gave something back) and is asked for
// again is made: the run does not stop for an operator.
func TestAGroupMakesAgainWhatIsOwed(t *testing.T) {
	kid := workflow.Define("kid", func(workflow.Ctx, string) (string, error) { return "", nil })
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		_, err := workflow.Spawn(ctx, "kids", kid, []string{"a"})
		return "out", err
	})
	pass := func(owed ...journal.OwedCall) (journal.PassResult, []journal.SpawnItem) {
		st, now := journal.NewMemoryJournal(), time.Unix(1000, 0)
		b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"x"`), Now: now})
		if err != nil {
			t.Fatal(err)
		}
		b.Instance, b.Owed = "i", owed
		s := &steps{seen: map[string]int{}}
		h := &sentStarter{stepStarter: stepStarter{s}}
		res := fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Now: now, Codec: stepCodec{codec.JSON(), s}, Starter: h})
		return res, h.items
	}
	_, sent := pass()
	if len(sent) != 1 {
		t.Fatalf("%d children were started", len(sent))
	}
	if res, again := pass(journal.OwedCall{Key: "kids#0", Request: sent[0].Identity, Attempt: 1, Kind: journal.KindSpawn}); res.End != journal.PassDone || len(again) != 1 {
		t.Errorf("made again: %s, %v, %d children were started", res.End, res.Err, len(again))
	}
}
