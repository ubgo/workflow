package backendtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// The randomised invariant test (design 12, C14; 13, "Randomised
// invariants"): several workers, each on its own engine over one backend,
// while random starts, cancels, signals, limit changes, stalled passes and
// stopped workers interleave. It checks that a limit key never has more
// running runs than the highest cap in force since its oldest live run
// started, that no run is lost (at the end every run reaches a final status
// once limits are lifted and signals sent), that no run ends done twice, and
// that no saved call result is ever replaced by another.
//
// WF_INVARIANT_FOR sets how long it runs (default 3s); it runs rounds of at
// most invRound each on a fresh backend. WF_INVARIANT_SEED fixes the first
// round's seed; each round prints its seed when it fails. It is not part
// of Suite: a backend's test calls Invariants on its own.

const (
	invRound    = 20 * time.Second
	invWorkers  = 3
	invMaxLive  = 80
	invLease    = 300 * time.Millisecond
	invStall    = 2 * invLease
	invEndLimit = 90 * time.Second
)

var invKeys = []string{"k0", "k1", "k2"}

// invIn is an invariant run's input.
type invIn struct {
	N     int
	Key   string
	Wait  bool
	Child bool
}

// Invariants runs the randomised invariant test on backends h makes. It
// needs limits, queries and prune, and a backend on its own real clock.
func Invariants(t *testing.T, h Harness) {
	total := 3 * time.Second
	if v := os.Getenv("WF_INVARIANT_FOR"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatalf("WF_INVARIANT_FOR: %v", err)
		}
		total = d
	}
	seed := time.Now().UnixNano()
	if v := os.Getenv("WF_INVARIANT_SEED"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			t.Fatalf("WF_INVARIANT_SEED: %v", err)
		}
		seed = n
	}
	end := time.Now().Add(total)
	rounds, runs := 0, 0
	for i := int64(0); time.Now().Before(end) || rounds == 0; i++ {
		d := min(invRound, time.Until(end))
		n, errs := invRoundRun(t, h, seed+i, max(d, time.Second))
		rounds, runs = rounds+1, runs+n
		if len(errs) > 0 {
			for _, e := range errs[:min(len(errs), 20)] {
				t.Error(e)
			}
			t.Fatalf("randomised invariants: round %d failed with seed %d (WF_INVARIANT_SEED=%d), %d errors", rounds, seed+i, seed+i, len(errs))
		}
	}
	t.Logf("randomised invariants: %d rounds, %d runs, first seed %d", rounds, runs, seed)
}

// invWorld is one round: the engines, what the test started and what it
// saw.
type invWorld struct {
	t    *testing.T
	be   engine.Backend
	rnd  *rand.Rand
	engs []*engine.Engine
	defs []workflow.Definition
	flow workflow.Flow[invIn, string]
	sig  workflow.Signal[int]

	mu      sync.Mutex
	errs    []string
	caps    map[string][]invCap               // per key: the caps in force over time
	live    map[string]map[int]time.Time      // per key: started runs not seen final, by N
	entered map[int]bool                      // runs that have entered a call: they won their slots
	running map[string]map[workflow.RunID]int // per key: runs inside a call now
	ids     map[int]workflow.RunID            // N to run
	waits   map[workflow.RunID]bool           // runs that wait for the signal
	done    map[workflow.RunID]int            // done notices per run
	outs    map[string]string                 // run and record key: the saved output
	workers []*invWorker
	stalls  int
	peak    int
}

type invCap struct {
	at time.Time
	l  engine.Limit
}

type invWorker struct {
	w    *engine.Worker
	done chan error
}

func (iw *invWorld) failf(format string, args ...any) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	iw.errs = append(iw.errs, fmt.Sprintf(format, args...))
}

// invRoundRun runs one round and returns how many runs it started and the
// invariants it saw broken.
func invRoundRun(t *testing.T, h Harness, seed int64, d time.Duration) (int, []string) {
	iw := &invWorld{t: t, be: h.New(t, clock.Real{}), rnd: rand.New(rand.NewSource(seed)), sig: workflow.NewSignal[int]("go"),
		caps: map[string][]invCap{}, live: map[string]map[int]time.Time{}, running: map[string]map[workflow.RunID]int{},
		entered: map[int]bool{}, ids: map[int]workflow.RunID{}, waits: map[workflow.RunID]bool{},
		done: map[workflow.RunID]int{}, outs: map[string]string{}}
	for _, c := range []engine.Capability{engine.CapLimits, engine.CapQuery} {
		if !engine.Has(iw.be, c) {
			t.Skipf("the backend lacks %s", c)
		}
	}
	for _, k := range invKeys {
		iw.caps[k] = []invCap{{l: engine.Max(2)}}
		iw.live[k] = map[int]time.Time{}
		iw.running[k] = map[workflow.RunID]int{}
	}
	iw.defs = iw.flows()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := 0; i < invWorkers; i++ {
		iw.engs = append(iw.engs, engine.New(iw.be, engine.Poll(10*time.Millisecond), engine.Lease(invLease),
			engine.Log(io.Discard), engine.Node("n"+strconv.Itoa(i)), engine.Observe(iw.observe)))
		iw.workers = append(iw.workers, iw.startWorker(ctx, i))
	}
	n := iw.chaos(ctx, d)
	iw.finish(ctx)
	cancel()
	for _, w := range iw.workers {
		<-w.done
	}
	iw.mu.Lock()
	defer iw.mu.Unlock()
	t.Logf("round seed %d: %d starts, %d done, %d stalled calls, peak %d runs of one key inside a call", seed, n, len(iw.done), iw.stalls, iw.peak)
	return n, iw.errs
}

// flows are the round's flows: a child that runs one call, and a flow
// limited by its input's key that runs calls, sleeps, may wait for a signal
// and may call the child.
func (iw *invWorld) flows() []workflow.Definition {
	child := workflow.Define("inv-child", func(ctx workflow.Ctx, in invIn) (string, error) {
		return workflow.Run(ctx, "work", iw.call(ctx, "", -1))
	})
	parent := workflow.Define("inv", func(ctx workflow.Ctx, in invIn) (string, error) {
		a, err := workflow.Run(ctx, "a", iw.call(ctx, in.Key, in.N))
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "nap", 5*time.Millisecond); err != nil {
			return "", err
		}
		if in.Wait {
			if _, err := workflow.Wait(ctx, "go", iw.sig); err != nil {
				return "", err
			}
		}
		if in.Child {
			if _, err := workflow.Call(ctx, "child", child, in); err != nil {
				return "", err
			}
		}
		b, err := workflow.Run(ctx, "b", iw.call(ctx, in.Key, in.N))
		return a + b, err
	}, workflow.Accepts(iw.sig)).LimitBy(2, func(in invIn) string { return in.Key })
	iw.flow = parent
	return []workflow.Definition{parent, child}
}

// invSeq makes every call's output unique, so a replaced output shows.
var invSeq struct {
	sync.Mutex
	n int
}

// call is a Run function that counts itself running under its run's limit
// key while it runs, and now and then stalls past the lease: it stops
// counting when the fenced pass's ctx ends, as the call's work would stop,
// but returns late anyway, as a call that ignores its ctx does.
func (iw *invWorld) call(wctx workflow.Ctx, key string, n int) func(context.Context) (string, error) {
	run := workflow.Info(wctx).Ref.ID
	return func(ctx context.Context) (string, error) {
		iw.mu.Lock()
		stall := iw.rnd.Intn(50) == 0
		pause := time.Duration(iw.rnd.Intn(4)) * time.Millisecond
		iw.mu.Unlock()
		if key != "" {
			iw.enter(key, run, n)
		}
		// The call leaves when its body returns, before the engine sees
		// the result, or when its ctx ends, whichever comes first.
		var once sync.Once
		leave := func() {
			if key != "" {
				once.Do(func() { iw.leave(key, run) })
			}
		}
		left := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				leave()
			case <-left:
			}
		}()
		if stall {
			iw.mu.Lock()
			iw.stalls++
			iw.mu.Unlock()
			time.Sleep(invStall)
		} else {
			time.Sleep(pause)
		}
		leave()
		close(left)
		invSeq.Lock()
		invSeq.n++
		out := strconv.Itoa(invSeq.n)
		invSeq.Unlock()
		return out + ";", nil
	}
}

// enter counts a run inside a call of key and checks the cap.
func (iw *invWorld) enter(key string, run workflow.RunID, in int) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	iw.entered[in] = true
	iw.running[key][run]++
	if iw.running[key][run] > 1 {
		iw.errs = append(iw.errs, fmt.Sprintf("run %s runs two calls of key %s at once", run, key))
	}
	n := len(iw.running[key])
	iw.peak = max(iw.peak, n)
	if bound, capped := iw.bound(key); capped && n > bound {
		iw.errs = append(iw.errs, fmt.Sprintf("key %s: %d runs inside a call, the highest cap since its oldest live run is %d", key, n, bound))
	}
}

func (iw *invWorld) leave(key string, run workflow.RunID) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if iw.running[key][run]--; iw.running[key][run] <= 0 {
		delete(iw.running[key], run)
	}
}

// bound is the highest cap of key in force since the oldest live run of the
// key that has entered a call was started. It holds: the holders of a key
// are at most the cap in force at the latest admission among them, which
// came after that run's admission, and so after its start. A run that has
// not entered a call yet is left out of the window, since a run blocked for
// long would make it loose. Under mu.
func (iw *invWorld) bound(key string) (int, bool) {
	from := time.Now()
	for n, at := range iw.live[key] {
		if iw.entered[n] && at.Before(from) {
			from = at
		}
	}
	hi, i := 0, 0
	caps := iw.caps[key]
	for i+1 < len(caps) && !caps[i+1].at.After(from) {
		i++
	}
	for ; i < len(caps); i++ {
		n, capped := caps[i].l.N()
		if !capped {
			return 0, false
		}
		hi = max(hi, n)
	}
	return hi, true
}

// observe checks every saved record and every run end the engines report.
func (iw *invWorld) observe(o journal.Observed) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if o.Record.Key != "" && o.Record.Status == journal.StatusDone && o.Record.Kind == journal.KindRun {
		k := string(o.Run) + "|" + o.Record.Key
		if prev, ok := iw.outs[k]; ok && prev != string(o.Record.Output) {
			iw.errs = append(iw.errs, fmt.Sprintf("run %s: the saved result of %s changed from %s to %s", o.Run, o.Record.Key, prev, o.Record.Output))
		}
		iw.outs[k] = string(o.Record.Output)
	}
	if o.Status == journal.RunDone {
		if iw.done[o.Run]++; iw.done[o.Run] > 1 {
			iw.errs = append(iw.errs, fmt.Sprintf("run %s ended done %d times", o.Run, iw.done[o.Run]))
		}
	}
}

// startWorker starts worker i on its engine.
func (iw *invWorld) startWorker(ctx context.Context, i int) *invWorker {
	w := iw.engs[i].Worker(engine.Slots(4))
	if err := w.Register(iw.defs...); err != nil {
		iw.t.Fatal(err)
	}
	iwk := &invWorker{w: w, done: make(chan error, 1)}
	go func() { iwk.done <- w.Start(ctx) }()
	return iwk
}

// chaos runs random operations for d and returns how many runs it started.
func (iw *invWorld) chaos(ctx context.Context, d time.Duration) int {
	end := time.Now().Add(d)
	n := 0
	swept := make(chan struct{})
	sctx, stop := context.WithCancel(ctx)
	go func() {
		defer close(swept)
		for sctx.Err() == nil {
			iw.sweep(sctx)
			time.Sleep(50 * time.Millisecond)
		}
	}()
	defer func() { stop(); <-swept }()
	for time.Now().Before(end) {
		iw.mu.Lock()
		op := iw.rnd.Intn(100)
		iw.mu.Unlock()
		switch {
		case op < 55:
			if iw.liveCount() < invMaxLive {
				iw.start(ctx, n)
				n++
			}
		case op < 62:
			iw.cancelOne(ctx)
		case op < 82:
			iw.signalOne(ctx)
		case op < 92:
			iw.changeLimit(ctx)
		case op < 94:
			iw.stopWorker(ctx)
		default:
			iw.signalOne(ctx)
		}
		time.Sleep(time.Duration(1+op%4) * time.Millisecond)
	}
	return n
}

func (iw *invWorld) liveCount() int {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	c := 0
	for _, m := range iw.live {
		c += len(m)
	}
	return c
}

// start starts run n with a random key, sometimes under an author's key
// that an earlier run may still hold.
func (iw *invWorld) start(ctx context.Context, n int) {
	iw.mu.Lock()
	in := invIn{N: n, Key: invKeys[iw.rnd.Intn(len(invKeys))], Wait: iw.rnd.Intn(3) == 0, Child: iw.rnd.Intn(3) == 0}
	var opts []workflow.StartOption
	if iw.rnd.Intn(5) == 0 {
		opts = append(opts, workflow.Key("s"+strconv.Itoa(iw.rnd.Intn(10))))
	}
	iw.live[in.Key][n] = time.Now()
	iw.mu.Unlock()
	h, err := iw.flow.Start(ctx, iw.engs[0], in, opts...)
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if err != nil {
		delete(iw.live[in.Key], n)
		if !errors.Is(err, workflow.ErrExists) && ctx.Err() == nil {
			iw.errs = append(iw.errs, fmt.Sprintf("start %d: %v", n, err))
		}
		return
	}
	iw.ids[n] = h.Ref().ID
	if in.Wait {
		iw.waits[h.Ref().ID] = true
	}
}

// inCall is, half the time, a run inside a call of a limit key: a cancel
// then lands while the run holds its slot, which it must keep until it
// settles.
func (iw *invWorld) inCall() (workflow.RunID, bool) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if iw.rnd.Intn(2) == 0 {
		return "", false
	}
	for _, k := range invKeys {
		for run := range iw.running[k] {
			return run, true
		}
	}
	return "", false
}

// pick is a random started run, or false.
func (iw *invWorld) pick() (workflow.RunID, bool) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if len(iw.ids) == 0 {
		return "", false
	}
	n := iw.rnd.Intn(len(iw.ids))
	for _, id := range iw.ids {
		if n == 0 {
			return id, true
		}
		n--
	}
	return "", false
}

func (iw *invWorld) cancelOne(ctx context.Context) {
	id, ok := iw.inCall()
	if !ok {
		id, ok = iw.pick()
	}
	if ok {
		err := iw.engs[1].Cancel(ctx, workflow.RunRef{ID: id})
		if err != nil && !errors.Is(err, workflow.ErrRunEnded) && ctx.Err() == nil {
			iw.failf("cancel %s: %v", id, err)
		}
	}
}

func (iw *invWorld) signalOne(ctx context.Context) {
	if id, ok := iw.pick(); ok {
		err := workflow.Send(ctx, iw.engs[2], workflow.RunRef{ID: id}, iw.sig, 1)
		if err != nil && !errors.Is(err, workflow.ErrRunEnded) && ctx.Err() == nil {
			iw.failf("signal %s: %v", id, err)
		}
	}
}

// changeLimit sets a random key's cap. The history records the higher of
// the old and the new cap before the write and the new one after it, so a
// lowered cap counts only once it is in force.
func (iw *invWorld) changeLimit(ctx context.Context) {
	iw.mu.Lock()
	key := invKeys[iw.rnd.Intn(len(invKeys))]
	l := engine.NoLimit
	if c := iw.rnd.Intn(10); c < 9 {
		l = engine.Max(c % 4)
	}
	old := iw.caps[key][len(iw.caps[key])-1].l
	iw.caps[key] = append(iw.caps[key], invCap{at: time.Now(), l: higher(old, l)})
	iw.mu.Unlock()
	err := iw.engs[0].SetLimit(ctx, key, l)
	iw.mu.Lock()
	iw.caps[key] = append(iw.caps[key], invCap{at: time.Now(), l: l})
	iw.mu.Unlock()
	if err != nil && ctx.Err() == nil {
		iw.failf("set limit %s: %v", key, err)
	}
}

func higher(a, b engine.Limit) engine.Limit {
	an, ac := a.N()
	bn, bc := b.N()
	if !ac || !bc {
		return engine.NoLimit
	}
	return engine.Max(max(an, bn))
}

// stopWorker stops a random worker in the middle of its passes, as a
// shutdown does, and starts a fresh one in its place.
func (iw *invWorld) stopWorker(ctx context.Context) {
	iw.mu.Lock()
	i := iw.rnd.Intn(len(iw.workers))
	old := iw.workers[i]
	iw.mu.Unlock()
	dctx, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
	_ = old.w.Drain(dctx)
	cancel()
	select {
	case err := <-old.done:
		if err != nil && ctx.Err() == nil {
			iw.failf("worker %d stopped with %v", i, err)
		}
	case <-time.After(invEndLimit):
		iw.failf("worker %d did not stop after Drain", i)
		return
	}
	w := iw.startWorker(ctx, i)
	iw.mu.Lock()
	iw.workers[i] = w
	iw.mu.Unlock()
}

// sweep forgets the live entries of runs that reached a final status.
func (iw *invWorld) sweep(ctx context.Context) {
	iw.mu.Lock()
	type ent struct {
		key string
		n   int
		id  workflow.RunID
	}
	var ents []ent
	for k, m := range iw.live {
		for n := range m {
			if id, ok := iw.ids[n]; ok {
				ents = append(ents, ent{k, n, id})
			}
		}
	}
	iw.mu.Unlock()
	for _, e := range ents {
		row, err := iw.be.Get(ctx, workflow.RunRef{ID: e.id})
		if err == nil && row.Status.Ended() {
			iw.mu.Lock()
			delete(iw.live[e.key], e.n)
			delete(iw.ids, e.n)
			iw.mu.Unlock()
		}
	}
}

// finish lifts every limit, sends every waiting run its signal and waits
// until every run of the backend, children included, has ended.
func (iw *invWorld) finish(ctx context.Context) {
	for _, k := range invKeys {
		iw.mu.Lock()
		iw.caps[k] = append(iw.caps[k], invCap{at: time.Now(), l: engine.NoLimit})
		iw.mu.Unlock()
		if err := iw.engs[0].SetLimit(ctx, k, engine.NoLimit); err != nil {
			iw.failf("lift limit %s: %v", k, err)
		}
	}
	iw.mu.Lock()
	var waits []workflow.RunID
	for id := range iw.waits {
		waits = append(waits, id)
	}
	iw.mu.Unlock()
	for _, id := range waits {
		err := workflow.Send(ctx, iw.engs[0], workflow.RunRef{ID: id}, iw.sig, 2, workflow.DeliveryID("final"))
		if err != nil && !errors.Is(err, workflow.ErrRunEnded) {
			iw.failf("final signal %s: %v", id, err)
		}
	}
	deadline := time.Now().Add(invEndLimit)
	for {
		open := iw.open(ctx)
		if len(open) == 0 {
			return
		}
		if time.Now().After(deadline) {
			for _, r := range open[:min(len(open), 10)] {
				iw.failf("run lost: %s (%s) is %s, due %v, waits %v, needs %v", r.ID, r.Flow, r.Status, r.DueAt, r.Waits, r.NeedsKey)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// open lists every run of the backend that has not ended. A failed or
// changed run counts as open: nothing in this test fails.
func (iw *invWorld) open(ctx context.Context) []engine.RunRow {
	var out []engine.RunRow
	q := engine.RunQuery{Limit: 500}
	for {
		page, err := iw.engs[0].Query(ctx, q)
		if err != nil {
			iw.failf("query: %v", err)
			return nil
		}
		for _, r := range page.Runs {
			if !r.Status.Ended() {
				out = append(out, r)
			}
		}
		if page.Next == "" {
			return out
		}
		q.After = page.Next
	}
}
