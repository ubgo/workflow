package workflow

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// defaultGrace is how long a stopped pass waits for code that is in no call before
// it abandons it, and how long a new call waits while nothing moves.
const defaultGrace = 5 * time.Second

// pass is one execution of a flow's body from the top, where finished calls
// return their saved results at once. A call that must wait ends its
// goroutine, so author code after it never runs while the run merely waits.
type pass struct {
	req     journal.PassRequest
	run     journal.Begun
	flow    string
	version int
	writer  string // the version and Go type of the body's output
	// limitKeys are the flow's limit keys of an input
	limitKeys func(input []byte) ([]journal.LimitKey, error)
	// checkInput reports an input that the flow could not read
	checkInput func(input []byte) error
	retry      RetryPolicy
	job        RetryPolicy
	accepts    map[string]reflect.Type
	codec      Codec
	codes      *ErrorCodes
	grace      time.Duration
	base       context.Context // the body's: the host cancels it
	store      context.Context // for the journal: never cancelled
	body       *callState      // the body as a job's one call

	fault   atomic.Pointer[error]
	hooked  atomic.Pointer[hookPanic] // host code panicked: nothing more is saved (hook.go)
	faulted chan struct{}
	closed  atomic.Bool // the pass is over: nothing more is saved, and no call begins
	isLost  atomic.Bool // the store refused a record of this pass, since another worker has the run

	mu       sync.Mutex // guards what follows; each of the three types says what it does not
	crew     crew       // the goroutines
	history  history    // the saved records
	ending   ending     // how the pass ends
	flowCall string     // the first call that made the body a flow
	jobUse   string     // what the body did as a job's one call
}

func newPass(ctx context.Context, req journal.PassRequest, s flowSettings) *pass {
	p := &pass{
		req:     req,
		run:     req.Begun,
		flow:    s.name,
		version: s.version,
		retry:   s.retry,
		job:     s.jobRetry,
		accepts: map[string]reflect.Type{},
		codec:   codecOr(req.Codec),
		grace:   req.Grace,
		base:    bodyCtx{ctx},
		store:   context.WithoutCancel(ctx),
		faulted: make(chan struct{}),
		history: newHistory(req.Limits),
	}
	p.crew = newCrew(p)
	p.ending.p = p
	p.guardHost()
	p.codes, _ = req.Codes.(*ErrorCodes)
	for _, a := range s.accepts {
		p.accepts[a.Name] = a.Type
	}
	if p.grace <= 0 {
		p.grace = defaultGrace
	}
	if p.req.MaxReclaims <= 0 {
		p.req.MaxReclaims = journal.DefaultMaxReclaims
	}
	if p.req.Now.IsZero() {
		p.req.Now = time.Now()
	}
	if p.run.KeyHash == "" {
		p.run.KeyHash = keyHashScheme(p.codec)
	}
	p.body = &callState{
		key: bodyKey(p.run.Instance, p.run.Declines),
		run: req.Run,
		dry: req.DryRun,
		hash: func(ctx context.Context, b []byte) (string, error) {
			return hashUnder(ctx, p.codec, p.run.KeyHash, b)
		},
	}
	return p
}

// callState is a running call's, with the pass's hash.
func (p *pass) callState(key string) *callState {
	return &callState{key: key, run: p.req.Run, dry: p.body.dry, hash: p.body.hash}
}

func (p *pass) codecInfo(key string, what journal.Payload) CodecInfo {
	return CodecInfo{Run: p.req.Run, RunKey: p.run.Key, Flow: p.flow, Key: key, Payload: what, Labels: p.run.Labels}
}

// seal passes plain JSON through the host's codec, within timeout when it is
// set. No cancel reaches it: what is sealed already happened, or is about to be
// saved.
func (p *pass) seal(key string, what journal.Payload, plain []byte, timeout time.Duration) ([]byte, error) {
	ctx := p.store
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	return sealPayload(ctx, p.codec, p.codecInfo(key, what), plain)
}

// open reads saved bytes through the codec that wrote them into v, with the
// one decode rule.
func (p *pass) open(codec, key string, what journal.Payload, b []byte, v any) error {
	return p.openAs(codec, p.codecInfo(key, what), b, v)
}

func (p *pass) openAs(codec string, info CodecInfo, b []byte, v any) error {
	plain, err := openPayload(p.base, p.codec, codec, info, b)
	if err != nil {
		return err
	}
	return decodeSaved(plain, v)
}

// save is err as the journal keeps it.
func (p *pass) save(err error) *journal.SavedError { return saveError(p.codes, err) }

// saveError is the one place an error becomes what the journal keeps, for a
// pass and for the engine alike. A saved text goes where payloads do not: to
// logs, traces and admin pages. So it quotes none that did not decode.
func saveError(codes *ErrorCodes, err error) *journal.SavedError {
	if err == nil {
		return nil
	}
	s := &journal.SavedError{Msg: err.Error(), Call: callKey(err)}
	s.Code, s.Type = codes.encode(err)
	us := undecodedIn(err, nil)
	// The longest first: a short text may be a part of a longer one.
	slices.SortStableFunc(us, func(a, b undecoded) int { return len(b.Error()) - len(a.Error()) })
	for _, u := range us {
		if text := u.Error(); text != "" {
			s.Msg = strings.ReplaceAll(s.Msg, text, u.withoutValue())
		}
	}
	s.Msg = readableText(s.Msg) // last: the texts to cut out are found as they are
	return s
}

// readableText is s as a store gives it back: JSON makes each byte that is not UTF-8
// U+FFFD. The pass that saves an error reads it so too, and not as the provider sent it.
func readableText(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return string([]rune(s))
}

// unreadable is how the pass ends when saved bytes do not open or decode. A
// codec that fails while the pass is being stopped says nothing, and one that
// cannot work now gives the run back; anything else is a mismatch of code and
// history.
func (p *pass) unreadable(err, mismatch error) error {
	if ie := p.interrupted(); ie != nil {
		return ie
	}
	if isGiveBack(err) {
		return err
	}
	return changedBy(mismatch)
}

// judgeLease is nil while the lease holds, by the host's clock.
func (p *pass) judgeLease() error {
	h, _ := p.req.Journal.(hostJournal)
	j, ok := h.j.(journal.LeaseJudge)
	if !ok {
		return nil
	}
	held := false
	if err := p.host("the lease", func() error { held = j.JudgeLease(); return nil }); err != nil {
		return err
	}
	if held {
		return nil
	}
	if ie := p.interrupted(); ie != nil {
		return ie
	}
	return interruption{journal.ErrLeaseLost}
}

// do runs the body and waits for every goroutine it owns.
func (p *pass) do(body func(Ctx) ([]byte, error)) journal.PassResult {
	if p.run.Count > 0 { // a plain job that saved nothing never reads the journal
		snap, err := p.req.Journal.Snapshot(p.store, p.req.Run)
		if err != nil {
			return p.ending.refused(asStoreError(err))
		}
		p.run.Declines = snap.Declines
		p.flowCall = p.history.load(snap.Records)
	}
	if p.flowCall == "" && p.run.BodyReclaims >= p.req.MaxReclaims {
		return p.ending.refused(fmt.Errorf("%w: %d workers that held the job died or lost it before it ended", errAbandoned, p.run.BodyReclaims))
	}
	if tried := p.run.BodyCut || p.run.BodyTries+p.run.BodySnoozes > 0; tried && p.job.Until > 0 && p.flowCall == "" && !p.req.Replay {
		now, err := p.clock()
		if err != nil {
			return p.ending.refused(err)
		}
		if p.job.untilPassed(p.run.BodyStarted, now) {
			return p.ending.lateJob()
		}
	}
	stop := context.AfterFunc(p.base, func() { // a cancel wakes the calls that wait for records
		p.mu.Lock()
		p.crew.cond.Broadcast()
		p.mu.Unlock()
	})
	defer stop()
	res := make(chan bodyEnd, 1)
	done := make(chan struct{})
	if err := p.judgeLease(); err != nil {
		return p.ending.refused(err)
	}
	if err := p.interrupted(); err != nil { // the lease ran out, or the run was cancelled, before the body began
		return p.ending.refused(err)
	}
	p.ending.began = true
	go p.root(body, res, done)
	p.crew.waitOrGrace(done)
	var end bodyEnd
	select {
	case end = <-res:
	default: // abandoned
	}
	p.crew.runBranches()
	settled := make(chan struct{})
	go func() { p.crew.branches.Wait(); close(settled) }()
	if p.stoppedClean(done) && !end.returned && p.ending.next == nil {
		p.crew.waitParked(settled)
	} else {
		p.crew.waitLeft(settled, end.err)
	}
	p.mu.Lock()
	p.closeLocked()
	p.mu.Unlock()
	out := p.ending.finish(end)
	out.LeftAfter = p.crew.leftAfter
	return out
}

// stoppedClean reports whether the body's goroutine is over with no fault and
// no cancel: it returned, parked or continued as new.
func (p *pass) stoppedClean(done chan struct{}) bool {
	select {
	case <-done:
		return p.fault.Load() == nil && p.base.Err() == nil
	default:
		return false
	}
}

// root runs the body in a goroutine of its own, so a park can end it.
func (p *pass) root(body func(Ctx) ([]byte, error), res chan<- bodyEnd, done chan<- struct{}) {
	var end bodyEnd
	defer func() {
		p.mu.Lock()
		p.crew.leave(0)
		p.mu.Unlock()
		res <- end
		close(done)
	}()
	defer func() {
		if v := recover(); v != nil { // code between calls panicked; a park is not a panic
			end.err, end.returned, end.panicked = panicError("in the flow's body", v), true, true
		}
	}()
	sc := newScope(p, p.base, false)
	sc.owner = p.crew.registerGoroutine()
	root := flowCtx{Context: p.base, sc: sc}
	end.out, end.err = body(root)
	end.returned = true
}

func panicError(where string, v any) error {
	return fmt.Errorf("workflow: panic %s: %s\n%s", where, panicText(v), debug.Stack())
}

// panicText is a panic's value as text. fmt survives a value whose Error or
// String panics, but not one that panics with itself.
func panicText(v any) (s string) {
	defer func() {
		if recover() != nil {
			s = fmt.Sprintf("a %T, whose text panics too", v)
		}
	}()
	return fmt.Sprint(v)
}

// interruptedOr is a codec's failure to write, unless the pass is being stopped: that
// then says why.
func (p *pass) interruptedOr(err error) error {
	if ie := p.interrupted(); ie != nil {
		return ie
	}
	return err
}

func (p *pass) interrupted() error {
	if p.base.Err() == nil {
		return nil
	}
	return interruption{causeOf(p.base)}
}

// causeOf is why ctx ended: the caller's own error, made safe to read.
func causeOf(ctx context.Context) error {
	return safeError(context.Cause(ctx), "in the cancel's cause")
}

// cutOff is the error of a call to the store, with why ctx ended when that may have cut
// the call off. What the store found, or refuses, stays as it is.
func cutOff(ctx context.Context, err error) error {
	if err == nil || ctx.Err() == nil {
		return err
	}
	return hostkit.WhyEnded(causeOf(ctx), err, ErrNotFound, ErrKeyConflict, ErrChanged, ErrRunEnded, ErrMisuse, ErrUnsupported,
		journal.ErrLeaseLost, journal.ErrStopping)
}

// stopCause is why a try ends without its own answer: the interruption, else
// the pass's fault, else a park of its goroutine. An After sees it.
func (p *pass) stopCause(ie error) error {
	if ie != nil {
		return ie
	}
	if f := p.fault.Load(); f != nil {
		return *f
	}
	if ie := p.interrupted(); ie != nil {
		return ie
	}
	return errParked
}

var errParked = errors.New("workflow: the run is parking")

func (p *pass) setFault(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.setFaultLocked(err)
}

// setFaultLocked keeps the first fault: from then on no call runs. What a branch that was
// given up does is no fault of the pass, which ends as it was. Only the end of a replay
// gives way, to a saved call that another branch reached before it and that does not match:
// the replay would else pass over it or not, as the branches happen to run.
func (p *pass) setFaultLocked(err error) {
	switch {
	case p.closed.Load():
	case p.fault.CompareAndSwap(nil, &err):
		close(p.faulted)
	case p.req.Replay && errors.As(*p.fault.Load(), new(*journal.ReplayEnd)) && errors.Is(err, ErrChanged):
		p.fault.Store(&err)
	}
	p.crew.cond.Broadcast()
}

// closeLocked ends the pass for every goroutine of it that is left: none saves anything or
// begins a call from then on, and one that waits for the saved records goes.
func (p *pass) closeLocked() {
	p.closed.Store(true)
	p.crew.cond.Broadcast()
}

// unwinding reports whether this goroutine already parked or continued as
// new: a saved call in a deferred function then does not run.
func (p *pass) unwinding(sc *scope) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return sc.down
}

// park records what the calling goroutine waits for; the caller then halts.
func (p *pass) park(sc *scope, ws ...journal.Waiting) error {
	p.mu.Lock()
	sc.down = true
	p.ending.park(ws)
	p.crew.cond.Broadcast()
	p.mu.Unlock()
	return p.halt(nil)
}

// clock is the host's time now, which every timer counts from. Failing to
// read it is a store error; it never falls back to this machine's clock.
func (p *pass) clock() (time.Time, error) {
	if p.req.Clock == nil || p.req.Replay {
		return p.req.Now, nil
	}
	t, err := p.req.Clock(p.store)
	if err != nil {
		return t, p.halt(storeError{fmt.Errorf("reading the clock: %w", err)})
	}
	return t, nil
}
