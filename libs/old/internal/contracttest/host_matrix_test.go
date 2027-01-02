package contracttest

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

// TestHostCodeMatrix guards against one class of bug: host code (a hook's
// Before or After, an Observer, the answers, the codec, the clock, the store)
// panics, fails, enters twice, re-enters the run or is slow, and the core makes
// an effect twice under a new key, loses a saved one, or leaves the run held.
// This test runs one flow with every call kind (Do, Run with a start and a
// send, Call, Spawn, Wait, a wait for a group, Sleep, the body) under every
// host-hook point times every misbehaviour, each fired once, and checks after
// each: every effect was made under one key, the run ended as it would have
// without the fault (or as that fault must end it), and the run was never left
// held.

var approveSignal = workflow.NewSignal[string]("approve")

// effectKeys keeps the keys each effect was made under.
type effectKeys struct {
	mu   sync.Mutex
	keys map[string]map[string]bool
}

func (l *effectKeys) add(effect, key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.keys[effect] == nil {
		l.keys[effect] = map[string]bool{}
	}
	l.keys[effect][key] = true
}

// ledgerHost is a Host whose starts and sends land in the ledger.
type ledgerHost struct {
	*host
	mu sync.Mutex
	l  *effectKeys
}

func (h *ledgerHost) Start(ctx context.Context, r workflow.StartRequest) (workflow.RunRef, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.l.add("start", r.Key)
	return h.host.Start(ctx, r)
}

func (h *ledgerHost) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.l.add("send", d.ID)
	return h.host.Deliver(ctx, to, d)
}

func everyCallFlow(l *effectKeys) workflow.Flow[string, string] {
	h := &ledgerHost{host: newHost(), l: l}
	retry := workflow.Retry(workflow.RetryPolicy{Attempts: 5})
	act := func(effect string) funcAct[string, string] {
		return keyedAct(effect, func(c context.Context, in string) (string, error) {
			k, _ := workflow.CallKey(c)
			l.add(effect+" "+in, k)
			if f, ok := c.Value(faultKey{}).(*hostFault); ok {
				f.derived.Add(1)
			}
			return in, nil
		})
	}
	kid := workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "ship", act("ship"), in, retry)
	})
	return workflow.Define("checkout", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", act("charge"), in, retry); err != nil {
			return "", err
		}
		if _, err := workflow.Run(ctx, "notify", func(c context.Context) (int, error) {
			if _, err := order.Start(c, h, 1); err != nil {
				return 0, err
			}
			return 0, workflow.Send(c, h, order.Key("k"), approveSignal, "a")
		}, retry); err != nil {
			return "", err
		}
		if _, err := workflow.Call(ctx, "one", kid, "a"); err != nil {
			return "", err
		}
		g, err := workflow.Spawn(ctx, "many", kid, []string{"b", "c"})
		if err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "many-done", g.Done()); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "approval", approveSignal); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "cool", time.Hour); err != nil {
			return "", err
		}
		return "done", nil
	}, workflow.Accepts(approveSignal))
}

// everyEffect are the effects a finished run made, each once.
var everyEffect = []string{"charge x", "start", "send", "ship a", "ship b", "ship c"}

// hostFault is one misbehaviour of one hook point, fired once, at the first
// host call that matches it.
type hostFault struct {
	point, target, mis string
	n                  int64 // for the codec and the clock: fire at the n-th call
	fired              atomic.Bool
	calls              atomic.Int64
	derived            atomic.Int64 // tries that ran with the ctx a Before derived
}

// faultGrace is the grace of every run here, and slow host code takes longer.
const faultGrace = 5 * time.Millisecond

func slower() { outlast(faultGrace) }

func (f *hostFault) take(match bool) bool {
	return match && f.fired.CompareAndSwap(false, true)
}

type faultKey struct{}

func (f *hostFault) nth() bool {
	return f.calls.Add(1) == f.n && f.fired.CompareAndSwap(false, true)
}

var hitStack atomic.Value

var errHostFault = errors.New("host fault")

// faultCodec is the store's codec, misbehaving once.
type faultCodec struct {
	workflow.Codec
	f *hostFault
}

func (c faultCodec) hit() error {
	if c.f.point == "codec" && c.f.nth() {
		hitStack.Store(string(debug.Stack()))
		if c.f.mis == "panic" {
			panic("codec bug")
		}
		return errHostFault
	}
	return nil
}

func (c faultCodec) Marshal(ctx context.Context, info workflow.CodecInfo, v any) ([]byte, error) {
	if err := c.hit(); err != nil {
		return nil, err
	}
	return c.Codec.Marshal(ctx, info, v)
}

func (c faultCodec) Unmarshal(ctx context.Context, info workflow.CodecInfo, b []byte, v any) error {
	if err := c.hit(); err != nil {
		return err
	}
	return c.Codec.Unmarshal(ctx, info, b, v)
}

// faultClock is the run's clock, panicking or slow once.
type faultClock struct {
	*clock.Fake
	f *hostFault
}

func (c faultClock) Now() time.Time {
	if c.f.point == "clock" && c.f.nth() {
		if c.f.mis == "panic" {
			panic("clock bug")
		}
		slower()
	}
	return c.Fake.Now()
}

// faultStore is the run's store, misbehaving once.
type faultStore struct {
	journal.InlineStore
	f *hostFault
}

func (s faultStore) misbehave(match bool, again func() error) error {
	if s.f.point != "store" || !s.f.take(match) {
		return nil
	}
	switch s.f.mis {
	case "panic":
		panic("store bug")
	case "error":
		return errHostFault
	case "twice":
		_ = again()
	case "slow":
		slower()
	}
	return nil
}

func (s faultStore) Put(ctx context.Context, run journal.RunID, lease journal.Lease, recs ...journal.Record) error {
	match := false
	for _, r := range recs {
		match = match || string(r.Kind) == s.f.target
	}
	if err := s.misbehave(match, func() error { return s.InlineStore.Put(ctx, run, lease, recs...) }); err != nil {
		return err
	}
	return s.InlineStore.Put(ctx, run, lease, recs...)
}

func (s faultStore) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	if err := s.misbehave(s.f.target == "snapshot", func() error { _, err := s.InlineStore.Snapshot(ctx, run); return err }); err != nil {
		return journal.Snapshot{}, err
	}
	return s.InlineStore.Snapshot(ctx, run)
}

func (s faultStore) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Run == "r" { // the store fails or panics before it takes the run
		if err := s.misbehave(s.f.target == "begin", func() error { return nil }); err != nil {
			return journal.Begun{}, err
		}
	}
	return s.InlineStore.Begin(ctx, req)
}

func (s faultStore) Settle(ctx context.Context, lease journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	if set.Run == "r" && !set.Abandon {
		if err := s.misbehave(s.f.target == "settle", func() error { return nil }); err != nil {
			return nil, err
		}
	}
	return s.InlineStore.Settle(ctx, lease, set)
}

func (s faultStore) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	return s.InlineStore.View(ctx, run)
}

type faultResult struct {
	out     string
	status  workflow.RunStatus
	err     error
	panics  []any
	ledger  map[string]map[string]bool
	passes  int
	errs    []string
	fired   bool
	reenter error
	ranIn   bool
	hooks   [2]int64 // Befores and Afters of the counting hook, which must match: After runs once per try
}

// runWithFault runs the flow to its end under fault f, one RunInline per pass as a
// host would after a crash or an error, at most 30 passes.
func runWithFault(f *hostFault) faultResult {
	l := &effectKeys{keys: map[string]map[string]bool{}}
	fl := everyCallFlow(l)
	mem := journal.NewMemoryJournal()
	st := journal.WithCodec(faultStore{mem, f}, faultCodec{codec.JSON(), f}) // the codec outside: a pass reads it from the store it is given
	ck := faultClock{clock.NewFake(startOf2026), f}
	var res faultResult
	var reentered atomic.Bool
	reenter := func() {
		if reentered.CompareAndSwap(false, true) {
			before := len(l.keys)
			_, res.reenter = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(ck))
			res.ranIn = len(l.keys) != before
		}
	}
	misbehave := func(match bool, next func() error) error {
		if !f.take(match) {
			return next()
		}
		switch f.mis {
		case "panic":
			panic(fmt.Sprintf("%s bug", f.point))
		case "error":
			return errHostFault
		case "twice":
			_ = next()
		case "reenter":
			reenter()
		case "slow":
			slower()
		}
		return next()
	}
	var befores, afters atomic.Int64
	count := workflow.Hooks{
		Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { befores.Add(1); return ctx },
		After:  func(context.Context, workflow.CallInfo, workflow.CallResult) { afters.Add(1) },
	}
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(ck), workflow.Hook(count), workflow.Grace(faultGrace)}
	if f.point == "before" || f.point == "after" {
		match := func(c workflow.CallInfo) bool {
			switch f.target {
			case "do":
				return c.Kind == journal.KindDo && c.Action == "charge"
			case "run":
				return c.Kind == journal.KindRun
			case "child do":
				return c.Kind == journal.KindDo && c.Action == "ship"
			}
			return false
		}
		h := workflow.Hooks{}
		if f.point == "before" { // every try runs with a derived ctx, the action checks it got it
			h.Before = func(ctx context.Context, c workflow.CallInfo) context.Context {
				_ = misbehave(match(c), func() error { return nil })
				return context.WithValue(ctx, faultKey{}, f)
			}
		} else {
			h.After = func(ctx context.Context, c workflow.CallInfo, r workflow.CallResult) {
				_ = misbehave(match(c), func() error { return nil })
			}
		}
		opts = append(opts, workflow.Hook(h))
	}
	if f.point == "observer" {
		opts = append(opts, workflow.Observe(func(o workflow.Observed) {
			match := string(o.Record.Kind) == f.target || f.target == "status" && o.Record.Kind == "" && o.Run == "r"
			_ = misbehave(match, func() error { return nil })
		}))
	}
	opts = append(opts, workflow.Answers(func(ctx context.Context, w workflow.Waiting) ([]byte, error) {
		var out []byte
		err := func() error {
			if f.point != "answers" {
				return nil
			}
			return misbehave(true, func() error { return nil })
		}()
		if err != nil {
			return nil, err
		}
		out = []byte(`"yes"`)
		return out, nil
	}))
	for res.passes = 1; res.passes <= 30; res.passes++ {
		var p any
		func() {
			defer func() { p = recover() }()
			res.out, res.err = workflow.RunInline(bg, fl, "x", opts...)
		}()
		if p != nil {
			res.panics = append(res.panics, p)
		}
		if res.err != nil {
			res.errs = append(res.errs, res.err.Error())
		}
		if v, err := mem.View(bg, "r"); err == nil && v.Status.Stopped() {
			res.status = v.Status
			break
		}
	}
	// A clean pass after the end: the run is not held, and its outcome stands.
	res.fired = !f.fired.CompareAndSwap(false, true) // disarm a fault this run never reached
	res.out, res.err = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(ck))
	res.ledger = l.keys
	res.hooks = [2]int64{befores.Load(), afters.Load()}
	return res
}

// countCalls is how many host calls a point makes in a run without faults.
func countCalls(point string) int64 {
	f := &hostFault{point: point, mis: "count", n: -1}
	runWithFault(f)
	return f.calls.Load()
}

func TestHostCodeMatrix(t *testing.T) {
	var cases []*hostFault
	for _, target := range []string{"do", "run", "child do"} { // a job's body has no hook
		for _, mis := range []string{"panic", "reenter", "slow"} { // a hook has no error to give
			cases = append(cases, &hostFault{point: "before", target: target, mis: mis})
		}
		for _, mis := range []string{"panic", "reenter", "slow"} {
			cases = append(cases, &hostFault{point: "after", target: target, mis: mis})
		}
	}
	for _, target := range []string{"do", "run", "call", "spawn", "wait", "sleep", "status"} {
		for _, mis := range []string{"panic", "reenter", "slow"} {
			cases = append(cases, &hostFault{point: "observer", target: target, mis: mis})
		}
	}
	// Answers runs between passes, while the run is not held: driving it is an
	// ordinary second caller (TestAnswersThatDrivesTheRun).
	for _, mis := range []string{"panic", "error", "slow"} {
		cases = append(cases, &hostFault{point: "answers", target: "wait", mis: mis})
	}
	for _, target := range []string{"do", "run", "call", "spawn", "wait", "sleep", "snapshot"} {
		for _, mis := range []string{"panic", "error", "twice", "slow"} {
			cases = append(cases, &hostFault{point: "store", target: target, mis: mis})
		}
	}
	for _, target := range []string{"begin", "settle"} {
		for _, mis := range []string{"panic", "error", "slow"} {
			cases = append(cases, &hostFault{point: "store", target: target, mis: mis})
		}
	}
	for _, point := range []string{"codec", "clock"} {
		n := countCalls(point)
		if n == 0 {
			t.Fatalf("the run never called the %s", point)
		}
		for i := int64(1); i <= n; i++ {
			mis := []string{"panic", "error"}
			if point == "clock" {
				mis = []string{"panic", "slow"}
			}
			for _, m := range mis {
				cases = append(cases, &hostFault{point: point, target: fmt.Sprintf("call %d of %d", i, n), mis: m, n: i})
			}
		}
	}
	for _, f := range cases {
		t.Run(f.point+"/"+f.target+"/"+f.mis, func(t *testing.T) {
			done := make(chan faultResult, 1)
			go func() { done <- runWithFault(f) }()
			var res faultResult
			select {
			case res = <-done:
			case <-time.After(30 * time.Second):
				t.Fatal("the run blocked")
			}
			if !res.fired {
				if f.n == 0 { // a point with a name, not the nth call of the codec or the clock
					t.Fatal("this run never reached the point: the case proves nothing")
				}
				t.Skip("this run never reached the hook")
			}
			checkAfterFault(t, f, res)
		})
	}
}

func checkAfterFault(t *testing.T, f *hostFault, res faultResult) {
	t.Helper()
	for effect, keys := range res.ledger {
		if len(keys) > 1 {
			var ks []string
			for k := range keys {
				ks = append(ks, k)
			}
			sort.Strings(ks)
			t.Errorf("%s was made under %d keys: %s", effect, len(keys), strings.Join(ks, ", "))
		}
	}
	if (f.mis == "reenter") && (res.reenter == nil || res.ranIn) {
		t.Errorf("a re-entry of the held run was let in: %v, made something: %v", res.reenter, res.ranIn)
	}
	// The faults that end the run by design: a codec that cannot write a value
	// fails the call that made it, and one that cannot read a value stops the
	// run as changed.
	if res.hooks[0] != res.hooks[1] {
		t.Errorf("the counting hook saw %d Befores and %d Afters: After runs once per try", res.hooks[0], res.hooks[1])
	}
	if f.point == "before" && f.derived.Load() == 0 {
		t.Errorf("no try ran with the ctx its Before derived")
	}
	// A codec's error is the codec's: a value it cannot write fails its call, one
	// it cannot read stops the run as changed.
	if f.point == "codec" && f.mis == "error" {
		if res.status != workflow.StatusDone && res.status != workflow.StatusFailed && res.status != workflow.StatusChanged {
			t.Fatalf("the codec's error ended the run %s (%v)", res.status, res.errs)
		}
		return
	}
	if res.status != workflow.StatusDone || res.out != "done" || res.err != nil {
		st, _ := hitStack.Load().(string)
		t.Fatalf("the run ended %s with %q, %v (panics %v, %d passes, errors %q)\n%s", res.status, res.out, res.err, res.panics, res.passes, res.errs, st)
	}
	for _, e := range everyEffect {
		if len(res.ledger[e]) != 1 {
			t.Errorf("%s was made under %d keys", e, len(res.ledger[e]))
		}
	}
}
