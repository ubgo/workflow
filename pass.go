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

	"github.com/ubgo/workflow/journal"
)

const (
	// defaultGrace is how long a stopped pass waits for its goroutines before
	// it abandons them, and how long a new call waits while nothing moves.
	defaultGrace       = 5 * time.Second
	defaultMaxReclaims = 5
	maxMaxRecords      = 99_999 // a position's count keeps five digits, as the key lengths assume
)

// pass is one execution of a flow's body from the top, where finished calls
// return their saved results at once. A call that must wait ends its
// goroutine, so author code after it never runs while the run merely waits.
type pass struct {
	req     journal.PassRequest
	run     journal.Begun
	flow    string
	version int
	writer  string // the version and Go type of the body's output
	retry   RetryPolicy
	job     RetryPolicy
	accepts map[string]reflect.Type
	codec   Codec
	codes   *ErrorCodes
	grace   time.Duration
	limits  journal.Limits
	base    context.Context // the body's: the host cancels it
	store   context.Context // for the journal: never cancelled
	body    *callState      // the body as a job's one call

	fault    atomic.Pointer[error]
	hooked   atomic.Pointer[hookPanic] // host code panicked: nothing more is saved (hook.go)
	faulted  chan struct{}
	closed   atomic.Bool
	inflight atomic.Int32 // calls running now
	branches sync.WaitGroup

	mu        sync.Mutex
	cond      *sync.Cond
	recs      map[string]journal.Record
	signals   []keptSignal
	counts    map[string]int  // uses of each id
	equal     map[string]int  // equal requests per kind, id and input
	items     map[string]bool // the identities of every Spawn item this attempt has
	branchIDs map[string]bool // ids used inside a branch
	pending   map[string]bool // saved records not reached yet
	reached   map[string]bool
	order     []string
	owners    map[int64]bool // goroutines the pass started
	active    int            // of those, the ones that can still reach a record
	waiters   int            // new calls waiting for records
	waitKey   string
	moved     time.Time // when a goroutine last made or finished a call
	bytes     int64     // of saved results
	seq       int64     // of the latest record, as this pass counts them
	flowCall  string    // the first call that made the body a flow
	unmade    bool      // a call was refused, since it is not what an earlier attempt gave back
	began     bool      // the body was started
	jobUse    string    // what the body did as a job's one call
	parked    int
	abandoned bool // branches were left blocked on plain Go after the body parked
	waits     []journal.Waiting
	wakeAt    time.Time
	next      *journal.Continue
	progress  []byte
	queue     []func() // branches held back, when they run one at a time
}

func newPass(ctx context.Context, req journal.PassRequest, s flowSettings) *pass {
	p := &pass{
		req:       req,
		run:       req.Begun,
		flow:      s.name,
		version:   s.version,
		retry:     s.retry,
		job:       s.jobRetry,
		accepts:   map[string]reflect.Type{},
		codec:     codecOr(req.Codec),
		grace:     req.Grace,
		limits:    req.Limits,
		base:      bodyCtx{ctx},
		store:     context.WithoutCancel(ctx),
		faulted:   make(chan struct{}),
		recs:      map[string]journal.Record{},
		counts:    map[string]int{},
		equal:     map[string]int{},
		branchIDs: map[string]bool{},
		pending:   map[string]bool{},
		reached:   map[string]bool{},
		owners:    map[int64]bool{},
		active:    1,
		moved:     time.Now(),
	}
	p.cond = sync.NewCond(&p.mu)
	p.guardHost()
	p.codes, _ = req.Codes.(*ErrorCodes)
	for _, a := range s.accepts {
		p.accepts[a.Name] = a.Type
	}
	if p.grace <= 0 {
		p.grace = defaultGrace
	}
	if p.limits.Records <= 0 {
		p.limits.Records = journal.DefaultMaxRecords
	}
	p.limits.Records = min(p.limits.Records, maxMaxRecords)
	if p.limits.Bytes <= 0 {
		p.limits.Bytes = journal.DefaultMaxBytes
	}
	if p.req.MaxReclaims <= 0 {
		p.req.MaxReclaims = defaultMaxReclaims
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
	s := codes.save(err)
	if s == nil {
		return nil
	}
	us := undecodedIn(err, nil)
	// The longest first: a short text may be a part of a longer one.
	slices.SortStableFunc(us, func(a, b undecoded) int { return len(b.Error()) - len(a.Error()) })
	for _, u := range us {
		if text := u.Error(); text != "" {
			s.Msg = strings.ReplaceAll(s.Msg, text, u.withoutValue())
		}
	}
	return s
}

// undecodedIn adds every decoder's failure inside err to us: a flow may join the
// errors of two calls.
func undecodedIn(err error, us []undecoded) []undecoded {
	switch e := err.(type) {
	case undecoded:
		return append(us, e)
	case interface{ Unwrap() error }:
		return undecodedIn(e.Unwrap(), us)
	case interface{ Unwrap() []error }:
		for _, x := range e.Unwrap() {
			us = undecodedIn(x, us)
		}
	}
	return us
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
			return p.refused(asStoreError(err))
		}
		p.load(snap)
	}
	if p.flowCall == "" && p.run.BodyReclaims >= p.req.MaxReclaims {
		return p.refused(fmt.Errorf("%w: %d workers that held the job died or lost it before it ended", errAbandoned, p.run.BodyReclaims))
	}
	if tried := p.run.BodyCut || p.run.BodyTries+p.run.BodySnoozes > 0; tried && p.job.Until > 0 && p.flowCall == "" && !p.req.Replay {
		now, err := p.clock()
		if err != nil {
			return p.refused(err)
		}
		if p.job.untilPassed(p.run.BodyStarted, now) {
			return p.lateJob()
		}
	}
	stop := context.AfterFunc(p.base, func() { // a cancel wakes the calls that wait for records
		p.mu.Lock()
		p.cond.Broadcast()
		p.mu.Unlock()
	})
	defer stop()
	res := make(chan bodyEnd, 1)
	done := make(chan struct{})
	if err := p.judgeLease(); err != nil {
		return p.refused(err)
	}
	if err := p.interrupted(); err != nil { // the lease ran out, or the run was cancelled, before the body began
		return p.refused(err)
	}
	p.began = true
	go p.root(body, res, done)
	p.waitOrGrace(done)
	var end bodyEnd
	select {
	case end = <-res:
	default: // abandoned
	}
	p.runBranches()
	settled := make(chan struct{})
	go func() { p.branches.Wait(); close(settled) }()
	if p.stoppedClean(done) && !end.returned && p.next == nil {
		p.waitParked(settled)
	} else {
		p.waitOrGrace(settled)
	}
	p.closed.Store(true)
	return p.finish(end)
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
		p.active--
		p.checkIdle()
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
	sc.owner = p.registerGoroutine()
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

// interruption is a pass its host cancelled: the run was cancelled, its lease
// was lost, or the host is stopping. A call that fails meanwhile failed
// because of it, so its error is not saved.
type interruption struct{ cause error }

func (e interruption) Error() string { return "workflow: the pass was stopped: " + e.cause.Error() }
func (e interruption) Unwrap() error { return e.cause }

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

// stopCause is why a try ends without its own answer: the interruption, else
// the pass's fault, else a park of its goroutine. An After sees it (4.2).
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

// setFaultLocked keeps the first fault: from then on no call runs.
func (p *pass) setFaultLocked(err error) {
	if p.fault.CompareAndSwap(nil, &err) {
		close(p.faulted)
	}
	p.cond.Broadcast()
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
	p.parked++
	for _, w := range ws {
		p.waits = append(p.waits, w)
		if !w.Until.IsZero() && (p.wakeAt.IsZero() || w.Until.Before(p.wakeAt)) {
			p.wakeAt = w.Until
		}
	}
	p.cond.Broadcast()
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
