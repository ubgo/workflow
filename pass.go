package workflow

import (
	"context"
	"errors"
	"fmt"
	"maps"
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
	p := &pass{req: req, run: req.Begun, flow: s.name, version: s.version, retry: s.retry, job: s.jobRetry, accepts: map[string]reflect.Type{},
		codec: codecOr(req.Codec), grace: req.Grace, limits: req.Limits, base: bodyCtx{ctx}, store: context.WithoutCancel(ctx), faulted: make(chan struct{}),
		recs: map[string]journal.Record{}, counts: map[string]int{}, equal: map[string]int{}, branchIDs: map[string]bool{}, pending: map[string]bool{},
		reached: map[string]bool{}, owners: map[int64]bool{}, active: 1, moved: time.Now()}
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
	p.body = &callState{key: bodyKey(p.run.Instance, p.run.Declines), run: req.Run, dry: req.DryRun, hash: func(ctx context.Context, b []byte) (string, error) {
		return hashUnder(ctx, p.codec, p.run.KeyHash, b)
	}}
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
			s.Msg = strings.ReplaceAll(s.Msg, text, u.discreet())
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

// refused is the result of a pass that never started its body.
func (p *pass) refused(err error) journal.PassResult {
	p.setFault(err)
	return p.finish(bodyEnd{})
}

// lateJob is the result of a plain job whose next try would start past its
// policy's Until: it does not start, and the job fails, never as a definite no.
func (p *pass) lateJob() journal.PassResult {
	saved := p.codes.late("job", p.run.BodyCut, p.run.BodyErr)
	return journal.PassResult{End: journal.PassFailed, Err: shown(p.codes, StatusFailed, saved), Saved: saved,
		BodyTries: p.run.BodyTries, BodySnoozes: p.run.BodySnoozes}
}

type bodyEnd struct {
	out      []byte
	err      error
	returned bool
	panicked bool
}

// leaseJudge is what the Journal of a host whose leases end may be too. The pass
// asks it last before the body begins, and before each action: when the lease has
// run out by the host's clock, JudgeLease cancels the pass's ctx and answers
// false. The time before that (a snapshot, a codec, a save) may have been long,
// and the host's own timer need not have had its turn yet.
type leaseJudge interface{ JudgeLease() (held bool) }

// judgeLease is nil while the lease holds, by the host's clock.
func (p *pass) judgeLease() error {
	h, _ := p.req.Journal.(hostJournal)
	j, ok := h.j.(leaseJudge)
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
		if p.job.over(p.run.BodyStarted, now) {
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
	sc.owner = p.own()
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

// load reads the run's history into the pass.
func (p *pass) load(snap journal.Snapshot) {
	p.run.Declines = snap.Declines
	took := map[string]bool{}
	for _, r := range snap.Records {
		if r.Took != "" {
			took[r.Took] = true
		}
	}
	for _, r := range snap.Records {
		if r.Kind == journal.KindSignal {
			p.keep(r, took[r.Key])
			continue
		}
		p.recs[r.Key] = r
		p.seq = max(p.seq, r.Seq)
		p.pending[r.Key] = true
		p.bytes += int64(len(r.Output))
		if r.RunsOrWaits() && p.flowCall == "" {
			p.flowCall = r.Key
		}
	}
}

// interruption is a pass its host cancelled: the run was cancelled, its lease
// was lost, or the host is stopping. A call that fails meanwhile failed
// because of it, so its error is not saved.
type interruption struct{ cause error }

func (e interruption) Error() string { return "workflow: the pass was stopped: " + e.cause.Error() }
func (e interruption) Unwrap() error { return e.cause }

// stopOr is a codec's failure to write, unless the pass is being stopped: that
// then says why.
func (p *pass) stopOr(err error) error {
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
func causeOf(ctx context.Context) error { return sound(context.Cause(ctx), "in the cancel's cause") }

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

// begin counts a call as in flight, until release, and then asks whether the
// pass still goes on: one that was stopped, or gives its run back, waits for the
// calls it counts, so a call is counted before anybody hears of it.
func (p *pass) begin() (release func(), err error) {
	p.inflight.Add(1)
	release = func() { p.inflight.Add(-1) }
	if ie := p.interrupted(); ie != nil || p.fault.Load() != nil {
		release()
		return nil, p.halt(ie)
	}
	return release, nil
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

// put saves a record under the pass's lease and shows it to the observer.
func (p *pass) put(r journal.Record) error {
	if p.closed.Load() {
		return p.halt(journal.ErrLeaseLost)
	}
	if err := p.hostPanicked(); err != nil {
		return err
	}
	if p.req.Replay { // the code needs more than the history holds
		return p.halt(&journal.ReplayEnd{Key: r.Key, Kind: r.Kind})
	}
	if r.Codec == "" {
		r.Codec = p.codec.Name()
	}
	p.mu.Lock()
	if old, made := p.recs[r.Key]; (r.Kind == journal.KindRun && !made || r.Request != "" && old.Request != r.Request) && !r.ReadOnly && !r.NoEffect {
		if err := p.another(r.Key, r.Compensates, r.Request); err != nil {
			p.mu.Unlock()
			return p.halt(fmt.Errorf("%w: %w", ErrChanged, err))
		}
	}
	err := p.req.Journal.Put(p.store, p.req.Run, p.req.Lease, r)
	if err == nil {
		r.Input = nil
		p.bytes += int64(len(r.Output) - len(p.recs[r.Key].Output))
		mine := r // the store numbers records in the order they are put, as this does
		if mine.Seq = p.recs[r.Key].Seq; mine.Seq == 0 {
			p.seq++
			mine.Seq = p.seq
		}
		p.recs[r.Key] = mine
		p.moved = time.Now()
	}
	p.mu.Unlock()
	if err != nil {
		return p.halt(asStoreError(err))
	}
	if p.req.Observe != nil {
		r.Canon = nil
		p.req.Observe(Observed{Run: p.req.Run, Pass: p.req.Pass, Flow: p.flow, Version: p.version, Instance: p.run.Instance, Generation: p.run.Generation, Attempt: p.run.Attempt, Record: r})
		return p.hostPanicked()
	}
	return nil
}

// waitParked waits for the branches of a body that parked. A branch may be
// blocked on the body through plain Go, and then never ends in this pass; so
// once no call has run for the grace, the branches left are abandoned. Their
// finished calls are saved, and the next pass runs them again over those.
func (p *pass) waitParked(branches <-chan struct{}) {
	tick := time.NewTicker(max(p.grace/50, time.Millisecond))
	defer tick.Stop()
	idle := time.Now()
	for {
		select {
		case <-branches:
			return
		case <-p.faulted:
			p.waitOrGrace(branches)
			return
		case <-p.base.Done():
			p.waitOrGrace(branches)
			return
		case <-tick.C:
		}
		p.mu.Lock()
		if p.inflight.Load() > 0 || p.moved.After(idle) {
			idle = time.Now()
		}
		if time.Since(idle) >= p.grace {
			p.abandoned = true
			p.mu.Unlock()
			return
		}
		p.mu.Unlock()
	}
}

// waitOrGrace waits for done. After a fault it waits up to the grace and
// abandons what is left. A pass that was cancelled, or that gives its run back,
// first waits for its calls in flight, however long they take: until they
// return, nobody else may make them.
func (p *pass) waitOrGrace(done <-chan struct{}) {
	select {
	case <-done:
		return
	case <-p.faulted:
	case <-p.base.Done():
	}
	f := p.fault.Load()
	if p.base.Err() != nil || f != nil && givesBack(*f) {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for p.inflight.Load() > 0 {
			select {
			case <-done:
				return
			case <-tick.C:
			}
		}
	}
	select {
	case <-done:
	case <-time.After(p.grace):
	}
}

// finish says how the pass ended. Host code that panics while it does (the
// codec sealing the output) gives the run back like a panic before it.
func (p *pass) finish(end bodyEnd) journal.PassResult {
	out := p.ending(end)
	if _, said := out.Err.(hookPanic); p.hooked.Load() != nil && !said {
		out = p.ending(end)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	out.Began = p.began && !(p.unmade && !p.ranAny()) // stopped at its first call or key: it sent nothing
	if out.Began && p.flowCall == "" {                // a plain job's: exactly one of the two, however the pass ended
		out.BodyKeyed = p.body.read.Load()
		out.BodyUnsure = !out.BodyKeyed
	}
	return out
}

// ranAny reports whether a call that runs or waits is saved (p.mu held).
func (p *pass) ranAny() bool {
	for _, r := range p.recs {
		if r.RunsOrWaits() {
			return true
		}
	}
	return false
}

// ending decides how the pass ended (p.mu held throughout). The first that holds
// wins: a fault, whatever the body made of it; a history the code did not
// follow; a park; what the body returned.
func (p *pass) ending(end bodyEnd) journal.PassResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := journal.PassResult{Reached: slices.Clone(p.order), Progress: p.progress}
	fault := p.fault.Load()
	if hp := p.hooked.Load(); hp != nil { // host code panicked: the run is given back, whatever the body did
		var e error = *hp
		fault = &e
	}
	if ie := p.interrupted(); ie != nil && fault == nil && (!end.returned || end.err != nil) {
		fault = &ie // the body stopped because its ctx did
	}
	if fault != nil {
		return p.stoppedAt(out, *fault)
	}
	switch {
	case p.parked > 0 && len(p.pending) > 0 && !p.abandoned:
		return p.endedAs(out, journal.PassChanged, p.unreachedError("the flow parked while"))
	case p.parked > 0 && !end.panicked: // one in a defer, after the park or a ContinueAsNew, fails the run
		out.End, out.WakeAt, out.Waiting = journal.PassWaiting, p.wakeAt, p.waits
		return out
	case !end.returned && p.next == nil:
		return p.endedAs(out, journal.PassFailed, errors.New("workflow: the flow's body ended its own goroutine"))
	case len(p.pending) > 0:
		return p.endedAs(out, journal.PassChanged, p.unreachedError("the flow returned while"))
	case p.next != nil && !end.panicked:
		if err := p.forgotten(); err != nil {
			return p.endedAs(out, journal.PassChanged, err)
		}
		out.End, out.Continue = journal.PassContinued, p.next
		return out
	case end.err != nil && p.flowCall == "":
		return p.jobFailed(out, end.err)
	case end.err != nil:
		return p.flowFailed(out, end.err)
	}
	return p.returned(out, end.out)
}

// endedAs is the end of a pass with an error.
func (p *pass) endedAs(out journal.PassResult, as journal.PassEnd, err error) journal.PassResult {
	out.Saved, err = p.saveAny(err, "in the run's error")
	out.End, out.Err = as, err
	return out
}

// stoppedAt is the end of a pass that stopped at a fault (p.mu held).
func (p *pass) stoppedAt(out journal.PassResult, fault error) journal.PassResult {
	res, _ := contained(fault, "in the run's error", func(err error, _ bool) journal.PassResult {
		res := out
		res.End = faultEnd(err)
		if res.End == journal.PassFailed && p.flowCall != "" {
			res.Anchor = p.anchor(err)
		}
		if res.End == journal.PassLost {
			res.GaveBack = isGiveBack(err)
			var missing *journal.MissingKeyError
			if errors.As(err, &missing) {
				res.NeedsKey = []string{missing.Need}
			}
		}
		res.Err, res.Saved = err, p.save(err)
		return res
	})
	return res
}

// flowFailed is the end of a flow whose body returned an error, which is read
// only under contained (p.mu held).
func (p *pass) flowFailed(out journal.PassResult, err error) journal.PassResult {
	res, _ := contained(err, "in the flow's error", func(err error, _ bool) journal.PassResult {
		res := out
		res.Anchor = p.anchor(err)
		if res.Anchor != "" && !wrapsCall(err, res.Anchor) {
			err = fmt.Errorf("%w (this error wraps no failed call, so a reset starts from the last one that failed, %s; wrap a call's error with %%w)", err, res.Anchor)
		}
		res.End, res.Err, res.Saved = journal.PassFailed, err, p.save(err)
		return res
	})
	return res
}

// returned is the end of a body that returned its result, plain (p.mu held).
// What is still owed is asked first: a run that forgot it does not end, whatever
// the codec says of the result.
func (p *pass) returned(out journal.PassResult, plain []byte) journal.PassResult {
	if err := p.forgotten(); err != nil {
		return p.endedAs(out, journal.PassChanged, err)
	}
	b, err := p.seal("", journal.PayloadOutput, plain, 0)
	if err != nil {
		switch ie := p.interrupted(); {
		case ie != nil:
			return p.endedAs(out, faultEnd(ie), ie)
		case p.flowCall == "": // the job's work is done, and its result is not kept
			return p.jobFailed(out, unsealedError(err))
		case isGiveBack(err): // every call is saved: the next pass only returns again
			out.GaveBack = true
			return p.endedAs(out, journal.PassLost, err)
		}
		return p.endedAs(out, journal.PassFailed, err)
	}
	out.End, out.Output, out.Codec, out.Writer = journal.PassDone, b, p.codec.Name(), p.writer
	return out
}

// unsealedError is a result the codec could not take: the work ran, and nobody
// has its answer. Whatever the codec said of it, it is neither permanent nor a
// definite no.
func unsealedError(err error) error {
	return errors.New("the call ran and its result could not be sealed: " + err.Error())
}

// forgotten reports what earlier attempts gave back, or may have, on a path that
// does not give it back again: the run would end as if the effect stood (p.mu
// held). A run below a compensation makes again all it did before, else it would
// end as if it had given back what nobody knows about, and its next generation
// would give it back under another key.
func (p *pass) forgotten() error {
	for _, o := range p.run.Owed {
		if p.isMade(o) {
			continue
		}
		if o.Effect == "" {
			return owes(o, "the code would now end without it")
		}
		return owes(o, "the code would now end as if "+o.Effect+" stood")
	}
	return nil
}

// isMade reports whether this attempt made an owed call again (p.mu held).
func (p *pass) isMade(o journal.OwedCall) bool {
	if o.Key == journal.FromBody { // the body that did it runs again, unless it is a flow now
		return p.flowCall == "" && p.body.read.Load()
	}
	if o.Request == "" {
		return false
	}
	return p.items[o.Request] || slices.ContainsFunc(slices.Collect(maps.Values(p.recs)), func(r journal.Record) bool { return r.Request == o.Request })
}

func owes(o journal.OwedCall, what string) error {
	of := "what " + o.Effect + " did"
	if o.Effect == "" {
		of = "something for a run above"
	}
	return fmt.Errorf("%w: %s of attempt %d gave back %s, or may have, and %s: a compensation is made again as it was, or not at all, so fix the code or its input, or start a new run once the provider shows what was given back", journal.ErrUnsettled, o.Key, o.Attempt, of, what)
}

// another refuses a call that gives something back beside what an earlier attempt
// gave back, or may have, while that is not made again yet: a refund of 85 beside
// one of 90 nobody knows about (p.mu held). asks are the requests it makes.
func (p *pass) another(key, undoes string, asks ...string) error {
	mine := func(o journal.OwedCall) bool { return o.Effect == "" || o.Effect == undoes }
	left := slices.DeleteFunc(slices.Clone(p.run.Owed), func(o journal.OwedCall) bool {
		return !mine(o) || p.isMade(o) || o.Request != "" && slices.Contains(asks, o.Request)
	})
	if len(left) == 0 {
		return nil
	}
	for _, a := range asks {
		if !slices.ContainsFunc(p.run.Owed, func(o journal.OwedCall) bool { return mine(o) && o.Request == a && a != "" }) {
			p.unmade = true
			return owes(left[0], key+" now asks for something else")
		}
	}
	return nil
}

// givesBack reports whether a pass that stopped at this fault gives its run
// back, so it waits for its calls in flight. A lost lease does not wait.
func givesBack(fault error) bool {
	back, _ := contained(fault, "in the run's error", func(err error, _ bool) bool {
		return faultEnd(err) == journal.PassLost && !errors.Is(err, journal.ErrLeaseLost)
	})
	return back
}

// faultEnd is how a pass that stopped at a fault ends.
func faultEnd(err error) journal.PassEnd {
	var ie interruption
	var se storeError
	var re *journal.ReplayEnd
	switch {
	case errors.As(err, &ie) && errors.Is(ie.cause, ErrCancelled):
		return journal.PassCancelled
	case errors.As(err, &ie), errors.As(err, &se), isGiveBack(err), errors.Is(err, journal.ErrLeaseLost), errors.As(err, new(hookPanic)):
		return journal.PassLost // nothing is settled: the run comes back
	case errors.As(err, &re):
		return journal.PassReplayed
	case errors.Is(err, ErrChanged):
		return journal.PassChanged
	}
	return journal.PassFailed
}

// jobFailed applies JobRetry to a body that saved nothing that runs or waits.
// The body's error is read only under contained, after the store's clock.
func (p *pass) jobFailed(out journal.PassResult, err error) journal.PassResult {
	out.BodyTries, out.BodySnoozes = p.run.BodyTries, p.run.BodySnoozes
	now, cerr := p.req.Now, error(nil)
	if p.req.Clock != nil && !p.req.Replay {
		now, cerr = p.req.Clock(p.store)
	}
	if cerr != nil {
		out.Saved, _ = p.saveAny(err, "in the job's error")
		out.End, out.Err = journal.PassLost, storeError{cerr}
		return out
	}
	first := p.run.BodyStarted
	if first.IsZero() {
		first = p.req.Now
	}
	res, _ := contained(err, "in the job's error", func(err error, plain bool) journal.PassResult {
		policy := p.job
		if plain {
			policy.DelayFor = nil // it may be what panicked
		}
		return p.jobVerdict(out, err, policy, first, now)
	})
	return res
}

// jobVerdict applies the job's policy to its body's error.
func (p *pass) jobVerdict(out journal.PassResult, err error, policy RetryPolicy, first, now time.Time) journal.PassResult {
	out.Err, out.Saved = err, p.save(err)
	if d, ok := snoozed(err); ok {
		at := now.Add(d)
		if out.BodySnoozes < maxSnoozes && (policy.Until <= 0 || at.Before(first.Add(policy.Until))) {
			out.BodySnoozes++
			out.End, out.WakeAt = journal.PassAgain, at
			return out
		}
		err = fmt.Errorf("workflow: the job snoozed %d times, the most a job may", out.BodySnoozes)
		if out.BodySnoozes < maxSnoozes {
			err = fmt.Errorf("workflow: the job asked to snooze past its policy's Until after %d snoozes", out.BodySnoozes)
		}
		out.End, out.Err, out.Saved = journal.PassFailed, err, p.save(err)
		return out
	}
	out.BodyTries++
	if at, ok := policy.next(out.BodyTries, first, now, err); ok {
		out.End, out.WakeAt = journal.PassAgain, at
		return out
	}
	out.End, out.BodyDefinite = journal.PassFailed, definite(err)
	return out
}

// anchor is the call an operator resets a failed run from: the failed call
// the error wraps, the earliest of several, else the last one that failed
// (p.mu held).
func (p *pass) anchor(err error) string {
	var last, wrapped journal.Record
	for _, r := range p.recs {
		if r.Status != journal.StatusFailed {
			continue
		}
		if wrapsCall(err, r.Key) && (wrapped.Key == "" || r.Seq < wrapped.Seq) {
			wrapped = r
		}
		if r.Seq > last.Seq || last.Key == "" || r.Seq == last.Seq && strings.Compare(r.Key, last.Key) > 0 {
			last = r
		}
	}
	if wrapped.Key != "" {
		return wrapped.Key
	}
	return last.Key
}

// wrapsCall reports whether err wraps this run's failed call key.
func wrapsCall(err error, key string) bool {
	switch x := err.(type) {
	case nil:
		return false
	case *CallError:
		return x.call == key // what it wraps is a child's, whose keys are its own
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(x.Unwrap(), func(e error) bool { return wrapsCall(e, key) })
	case interface{ Unwrap() error }:
		return wrapsCall(x.Unwrap(), key)
	}
	return false
}
