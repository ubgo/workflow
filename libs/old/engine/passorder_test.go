package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// onePass is a child run that waits for the one pass this test lets it have, while
// its parent waits for the child. said is all that the pass does to others, in
// order: what it writes, what it tells and what it logs.
type onePass struct {
	r    *rig
	asks bool // the run is asked to cancel when the case says so
	kid  workflow.RunID
	stop context.CancelFunc // the host stops the worker

	mu     sync.Mutex
	said   []string
	wrote  []journal.Settlement
	passed atomic.Bool // the one claim came

	// What a case sets; nil: nothing.
	clk       clock.Clock
	opts      []engine.Option
	workOpts  []engine.WorkerOption
	later     time.Duration                  // how long the run waits for its worker
	starts    func(eng *engine.Engine)       // called with the worker's engine before the worker starts
	ready     func()                         // called when the run exists, before its worker starts
	onClaim   func(cs []backend.Claimed)     // between the claim and its answer
	onCall    func(method string) error      // asked first by every method of the backend
	onSettle  func(journal.Settlement) error // an error is the backend's answer
	onRunning func()                         // after the running notice, in the observer
	onLeft    func()                         // after the notice that ends the pass, in the observer
}

func (p *onePass) say(line string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.said = append(p.said, line)
}

// cancel asks the run to cancel while its worker has it.
func (p *onePass) cancel() {
	if p.asks {
		if _, err := p.r.be.Cancel(p.r.ctx, p.kid); err != nil {
			p.r.t.Error(err)
		}
	}
}

// Write takes the engine's log, and keeps the lines about a run and about a panic
// of its pass.
func (p *onePass) Write(b []byte) (int, error) {
	var l struct{ Level, Msg, Run, Where string }
	if err := json.Unmarshal(b, &l); err != nil {
		return 0, err
	}
	if l.Run != "" || l.Where == "pass" {
		msg := l.Msg
		if len(msg) > 100 {
			msg, _, _ = strings.Cut(msg, ":")
		}
		p.say("log: " + msg)
	}
	return len(b), nil
}

func (p *onePass) observe(o journal.Observed) {
	if o.Status == journal.RunCreated || o.Status == "" && o.Left == "" { // a start, or a record
		return
	}
	who := o.Flow
	if o.Pass != "" {
		who = "pass"
	}
	p.say(strings.Join(slices.DeleteFunc([]string{who, string(o.Left), string(o.Status)}, func(s string) bool { return s == "" }), " "))
	switch {
	case o.Status == journal.RunRunning && p.onRunning != nil:
		p.onRunning()
	case o.Left != "" && p.onLeft != nil:
		p.onLeft()
	}
}

func (p *onePass) settle(ctx context.Context, l journal.Lease, s journal.Settlement) (cs []journal.Change, err error) {
	what := "write " + string(s.Status)
	if s.Abandon {
		what = "write give back now"
		if s.DueAt.After(s.Now) {
			what = "write give back later"
		}
	}
	p.mu.Lock()
	p.wrote = append(p.wrote, s)
	p.mu.Unlock()
	if p.onSettle != nil {
		err = p.onSettle(s)
	}
	if err == nil {
		cs, err = p.r.be.Settle(ctx, l, s)
	}
	if err != nil {
		what += ", refused"
	}
	p.say(what)
	return cs, err
}

func (p *onePass) claim(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if p.passed.Load() {
		return nil, nil, nil
	}
	cs, changes, err := p.r.be.Claim(ctx, q)
	if len(cs) > 0 {
		if p.onClaim != nil {
			p.onClaim(cs)
		}
		p.passed.Store(true)
		changed()
	}
	return cs, changes, err
}

// run lets the run have its one pass and returns when that is over and has said all.
func (p *onePass) run(t *testing.T, kid workflow.Flow[in, out]) {
	r := p.r
	par := workflow.Define("par", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "k", kid, v) })
	first := r.worker0(r.eng, par)
	ended := begin(r.ctx, first)
	h, err := par.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent waits for its child", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	if err := first.Drain(r.ctx); err != nil {
		t.Fatal(err)
	}
	_ = stopped(t, ended) // so no timer of it is left on the clock
	p.kid = r.only("kid").ID
	if p.ready != nil {
		p.ready()
	}
	r.fk.Advance(p.later)
	be := &hooked{Backend: r.be, claim: p.claim, settle: p.settle, before: func(_ context.Context, method string) error {
		if p.onCall == nil {
			return nil
		}
		return p.onCall(method)
	}}
	clk := p.clk
	if clk == nil {
		clk = r.fk
	}
	eng := engine.New(be, append([]engine.Option{engine.Clock(clk), logTo(p), engine.Poll(time.Hour), engine.Lease(lateLease),
		engine.GiveBackDelay(time.Hour), engine.Observe(p.observe)}, p.opts...)...)
	w := eng.Worker(append([]engine.WorkerOption{engine.Slots(1)}, p.workOpts...)...)
	if err := w.Register(kid); err != nil {
		t.Fatal(err)
	}
	if p.starts != nil {
		p.starts(eng)
	}
	ctx, stop := context.WithCancel(r.ctx)
	defer stop()
	p.stop = stop
	done := begin(ctx, w)
	r.eventually("the claim", p.passed.Load)
	if err := w.Drain(r.ctx); err != nil {
		t.Fatal(err)
	}
	_ = stopped(t, done)
}

func newOnePass(t *testing.T, asks bool) *onePass { return &onePass{r: newFakeRig(t), asks: asks} }

// kidFlow is the child as a plain job.
func kidFlow(body func(ctx workflow.Ctx) error, opts ...workflow.DefineOption) workflow.Flow[in, out] {
	return workflow.Define("kid", func(ctx workflow.Ctx, _ in) (out, error) { return out{N: 1}, body(ctx) }, opts...)
}

func fine(workflow.Ctx) error { return nil }

func oneKey(in) string { return "kid:k" }

// brokenClock is a host's clock that panics when a timer of d is asked for.
type brokenClock struct {
	*fakeClock
	d time.Duration
}

func (c brokenClock) NewTimer(d time.Duration) clock.Timer {
	if d == c.d {
		panic("the clock broke")
	}
	return c.fakeClock.NewTimer(d)
}

// passOrder is one way a pass ends. want is what is said, and asked what is said
// when the run was asked to cancel while the pass had it, nil when that is no case
// of its own.
type passOrder struct {
	set         func(p *onePass) workflow.Flow[in, out]
	want, asked []string
}

const (
	logLate   = "log: the lease ran out before the body began: the run goes back"
	logPanic  = "log: a call panicked; the worker lives on"
	backNow   = "write give back now"
	backLater = "write give back later"
)

// beforeThePass are the ways a run leaves a worker that began no pass of it: no
// notice names a pass, and a run that goes back is no news.
func beforeThePass() map[string]passOrder {
	const pastLease, pastFence = lateLease + time.Second, lateLease - time.Second
	ended := []string{"kid cancelled", "par queued"}
	outside := func(answer func() (int, error)) func(p *onePass) workflow.Flow[in, out] {
		return func(p *onePass) workflow.Flow[in, out] {
			p.workOpts = []engine.WorkerOption{engine.HeldOutside(func(context.Context, string) (int, error) { p.cancel(); return answer() })}
			return kidFlow(fine).LimitBy(1, oneKey)
		}
	}
	lateBy := func(p *onePass) {
		p.cancel()
		if p.asks { // past the lease the cancel would be the next claim's to carry out
			p.r.fk.Advance(pastFence)
			return
		}
		p.r.fk.Advance(pastLease)
	}
	return map[string]passOrder{
		"past its timeout": {func(p *onePass) workflow.Flow[in, out] {
			p.later = 2 * time.Minute
			return kidFlow(fine, workflow.Timeout(time.Minute))
		}, []string{"write cancelled", "kid cancelled", "par queued"}, nil},
		"its limit key cannot be made": {func(p *onePass) workflow.Flow[in, out] {
			var broken atomic.Bool
			p.ready = func() { broken.Store(true) }
			return kidFlow(fine).LimitBy(1, func(v in) string {
				if broken.Load() {
					panic("no key")
				}
				return oneKey(v)
			})
		}, []string{"write failed", "kid failed", "par queued"}, nil},
		"its limit is full": {func(p *onePass) workflow.Flow[in, out] {
			p.ready = func() {
				if err := p.r.eng.SetLimit(p.r.ctx, "kid:k", backend.MaxRuns(0)); err != nil {
					p.r.t.Fatal(err)
				}
			}
			p.onCall = func(method string) error {
				if method == "Admit" {
					p.cancel()
				}
				return nil
			}
			return kidFlow(fine).LimitBy(1, oneKey)
		}, nil, ended},
		"the admission fails": {outside(func() (int, error) { return 0, errors.New("the count is down") }),
			[]string{"log: HeldOutside failed: nothing admitted under the key", backLater},
			slices.Concat([]string{"log: HeldOutside failed: nothing admitted under the key", backLater}, ended)},
		"the admission panics": {outside(func() (int, error) { panic("the count broke") }),
			[]string{logPanic, backLater}, slices.Concat([]string{logPanic, backLater}, ended)},
		"the claim is late": {func(p *onePass) workflow.Flow[in, out] {
			p.onClaim = func([]backend.Claimed) { lateBy(p) }
			return kidFlow(fine)
		}, []string{logLate, backNow}, slices.Concat([]string{logLate, backNow}, ended)},
		"the admission is late": {func(p *onePass) workflow.Flow[in, out] {
			p.workOpts = []engine.WorkerOption{engine.HeldOutside(func(context.Context, string) (int, error) { lateBy(p); return 0, nil })}
			return kidFlow(fine).LimitBy(1, oneKey)
		}, []string{logLate, backNow}, slices.Concat([]string{logLate, backNow}, ended)},
		"the claim is late and the run is another's": {func(p *onePass) workflow.Flow[in, out] {
			p.onClaim = func([]backend.Claimed) { lateBy(p) }
			p.onSettle = func(journal.Settlement) error { return journal.ErrLeaseLost }
			return kidFlow(fine)
		}, []string{logLate, backNow + ", refused"}, nil},
		"the worker was stopped": {func(p *onePass) workflow.Flow[in, out] {
			p.onClaim = func([]backend.Claimed) { p.cancel(); p.stop() }
			return kidFlow(fine)
		}, []string{backNow}, slices.Concat([]string{backNow}, ended)},
		"the claim names a body the worker has not": {func(p *onePass) workflow.Flow[in, out] {
			p.onClaim = func(cs []backend.Claimed) { p.cancel(); cs[0].Body = 99 }
			return kidFlow(fine)
		}, []string{backNow}, slices.Concat([]string{backNow}, ended)},
	}
}

// inThePass are the ways a pass ends that was told as running: one notice ends it,
// the notices of the runs it changed follow, and a line about its settle is last.
func inThePass() map[string]passOrder {
	ended := []string{"pass settled cancelled", "par queued"}
	broken := []string{"pass running", backLater, "log: an observer panicked before the pass; the run was given back"}
	late := []string{"pass running", logLate, backNow}
	lost := []string{"pass running", "log: the pass gave the run back", backLater}
	halted := []string{"pass running", backNow}
	panicked := []string{"pass running", "pass gave back", logPanic, backLater}
	refuse := func(err error) func(p *onePass) workflow.Flow[in, out] {
		return func(p *onePass) workflow.Flow[in, out] {
			p.onSettle = func(journal.Settlement) error { return err }
			return kidFlow(fine)
		}
	}
	return map[string]passOrder{
		"settled": {func(p *onePass) workflow.Flow[in, out] { return kidFlow(fine) },
			[]string{"pass running", "write done", "pass settled done", "par queued"}, nil},
		"continued": {func(p *onePass) workflow.Flow[in, out] {
			return kidFlow(func(ctx workflow.Ctx) error { return workflow.Ref[in, out]("kid").ContinueAsNew(ctx, in{ID: "next"}) })
		}, []string{"pass running", "write queued", "pass continued", "pass settled queued"}, nil},
		"the body panics": {func(p *onePass) workflow.Flow[in, out] {
			return kidFlow(func(workflow.Ctx) error { panic("a bug") }, workflow.JobRetry(workflow.RetryPolicy{Attempts: 1}))
		}, []string{"pass running", "write failed", "pass settled failed", "par queued"}, nil},
		"an observer panics on its end": {func(p *onePass) workflow.Flow[in, out] {
			p.onLeft = func() { panic("a broken observer") }
			return kidFlow(fine)
		}, []string{"pass running", "write done", "pass settled done", "log: an observer panicked", "par queued"}, nil},
		"an observer panics on its start": {func(p *onePass) workflow.Flow[in, out] {
			p.onRunning = func() { p.cancel(); panic("a broken observer") }
			return kidFlow(fine)
		}, append(slices.Clone(broken), "pass gave back"), slices.Concat(broken, ended)},
		"it is late before its body": {func(p *onePass) workflow.Flow[in, out] {
			p.onRunning = func() { p.cancel(); p.r.fk.Advance(lateLease - time.Second) }
			return kidFlow(fine)
		}, append(slices.Clone(late), "pass gave back"), slices.Concat(late, ended)},
		"it gives its run back": {func(p *onePass) workflow.Flow[in, out] {
			p.opts = []engine.Option{engine.Codec(&awayCodec{Codec: codec.JSON(), hit: func(seal bool, i journal.CodecInfo) bool {
				return seal && i.Payload == journal.PayloadOutput && i.Key == ""
			}})}
			return kidFlow(func(ctx workflow.Ctx) error {
				_, err := workflow.Run(ctx, "one", func(context.Context) (int, error) { p.cancel(); return 1, nil })
				return err
			})
		}, append(slices.Clone(lost), "pass gave back"), slices.Concat(lost, ended)},
		"the host stops it": {func(p *onePass) workflow.Flow[in, out] {
			return kidFlow(func(ctx workflow.Ctx) error { p.cancel(); p.stop(); <-ctx.Done(); return ctx.Err() })
		}, append(slices.Clone(halted), "pass stopped"), slices.Concat(halted, ended)},
		"its lease ran out in the body": {func(p *onePass) workflow.Flow[in, out] {
			clk := &armed{fakeClock: p.r.fk, d: lateLease / 3} // the keeper's, which waits that long for a renewal
			p.clk = clk
			return kidFlow(func(ctx workflow.Ctx) error {
				if !within(p.r.ctx, waitMax, func() bool { return clk.set.Load() > 0 }) { // a jump before that is one the keeper does not see
					return errors.New("the keeper set no timer")
				}
				p.r.fk.Advance(lateLease + time.Second)
				<-ctx.Done()
				return ctx.Err()
			})
		}, []string{"pass running", "pass lease lost"}, nil},
		"its lease was lost at the settle": {refuse(journal.ErrLeaseLost),
			[]string{"pass running", "write done, refused", "pass lease lost"}, nil},
		"its settle fails": {refuse(fmt.Errorf("%w: the store takes no such end", workflow.ErrMisuse)),
			[]string{"pass running", "write done, refused", "log: settle failed", "pass settle failed"}, nil},
		"its settle runs into the lease, with many children": {func(p *onePass) workflow.Flow[in, out] {
			p.onSettle = func(journal.Settlement) error { p.r.fk.Advance(lateLease); return context.DeadlineExceeded }
			stay := workflow.Define("stay", func(_ workflow.Ctx, i int) (int, error) { return i, nil }) // no worker has it
			return kidFlow(func(ctx workflow.Ctx) error {
				_, err := workflow.Spawn(ctx, "stay", stay, make([]int, 150), workflow.CountsOnly())
				return err
			})
		}, []string{"pass running", "write done, refused", "log: settle failed", "pass settle failed", "log: the run may not be able to end"}, nil},
		"the store does not tell the time": {func(p *onePass) workflow.Flow[in, out] {
			var down atomic.Bool
			p.onCall = func(method string) error {
				if method == "Now" && down.Load() {
					p.r.fk.Advance(lateLease) // it does not come back while the lease lasts
					return errors.New("the store is down")
				}
				return nil
			}
			return kidFlow(func(workflow.Ctx) error { down.Store(true); return nil })
		}, []string{"pass running", "log: settle: no clock", "pass settle failed"}, nil},
		"the engine panics beside the body": {func(p *onePass) workflow.Flow[in, out] {
			p.clk = brokenClock{p.r.fk, 7 * time.Minute}
			p.onRunning = p.cancel
			return kidFlow(fine, workflow.Timeout(7*time.Minute))
		}, panicked, slices.Concat(panicked, []string{"kid cancelled", "par queued"})},
	}
}

// However a run leaves its worker, what it writes, tells and logs comes in one
// order: the write, the notice of the run itself, those of the other runs the write
// changed, and then the line that explains a settle that failed. A run that was
// asked to cancel meanwhile is told cancelled, once.
func TestTheOrderInWhichAPassSpeaks(t *testing.T) {
	for part, ways := range map[string]map[string]passOrder{"before the pass": beforeThePass(), "in the pass": inThePass()} {
		for name, way := range ways {
			check := func(t *testing.T, asks bool, want []string) {
				t.Parallel()
				p := newOnePass(t, asks)
				p.run(t, way.set(p))
				if !slices.Equal(p.said, want) {
					t.Errorf("it said\n\t%s\nwant\n\t%s", strings.Join(p.said, "\n\t"), strings.Join(want, "\n\t"))
				}
			}
			t.Run(part+"/"+name, func(t *testing.T) { check(t, false, way.want) })
			if way.asked != nil {
				t.Run(part+"/"+name+", asked to cancel", func(t *testing.T) { check(t, true, way.asked) })
			}
		}
	}
}

// A give-back after a panic of the engine says of the body what the pass knew:
// that it may have acted while the pass was on its way, and what the pass said of
// it once that was over.
func TestAGiveBackAfterAPanicKnowsTheBody(t *testing.T) {
	last := func(t *testing.T, p *onePass, n int) journal.Settlement {
		if len(p.wrote) != n || !p.wrote[n-1].Abandon {
			t.Fatalf("it wrote %+v, want %d and the last a give-back", p.wrote, n)
		}
		return p.wrote[n-1]
	}
	t.Run("on its way", func(t *testing.T) {
		p := newOnePass(t, false)
		p.clk = brokenClock{p.r.fk, 7 * time.Minute}
		p.run(t, kidFlow(fine, workflow.Timeout(7*time.Minute)))
		if s := last(t, p, 1); !s.BodyUnsure || s.BodyKeyed || s.Unbegun {
			t.Errorf("the give-back: %+v, want a body that began and may have acted", s)
		}
	})
	for _, keyed := range []bool{false, true} {
		t.Run(fmt.Sprintf("over, its key read %v", keyed), func(t *testing.T) {
			p := newOnePass(t, false)
			p.clk = brokenClock{p.r.fk, 100 * time.Millisecond} // the wait before a failed settle's second try
			var tries atomic.Int32
			p.onSettle = func(journal.Settlement) error {
				if tries.Add(1) == 1 {
					return errors.New("connection reset by peer")
				}
				return nil
			}
			p.run(t, kidFlow(func(ctx workflow.Ctx) error {
				if keyed {
					workflow.CallKey(ctx)
				}
				return nil
			}))
			if s := last(t, p, 2); s.BodyKeyed != keyed || s.BodyUnsure == keyed || s.Unbegun {
				t.Errorf("the give-back: %+v, want one of a body that began, its key read %v", s, keyed)
			}
		})
	}
}

// Who waits for a run hears at once that its pass ended it, by a settle or by the
// give-back of a late pass: the clock stands still, so no poll finds it.
func TestTheEndOfAPassWakesWhoWaits(t *testing.T) {
	for name, way := range map[string]passOrder{
		"a settle": inThePass()["settled"], "a late give-back": beforeThePass()["the claim is late"],
	} {
		t.Run(name, func(t *testing.T) {
			p := newOnePass(t, true)
			kid := way.set(p)
			ended := make(chan workflow.RunStatus, 1)
			p.starts = func(eng *engine.Engine) {
				set := p.r.fk.Pending()
				go func() {
					o, err := eng.Wait(p.r.ctx, workflow.RunRef{ID: p.kid})
					if err != nil {
						o.Status = workflow.RunStatus(err.Error()) // told below: this may outlive the test
					}
					ended <- o.Status
				}()
				p.r.eventually("the wait's poll set", func() bool { return p.r.fk.Pending() > set })
			}
			p.run(t, kid)
			if s := recv(t, ended, "the end of the run"); s != journal.RunDone && s != journal.RunCancelled {
				t.Errorf("the run is %q, want it ended", s)
			}
		})
	}
}
