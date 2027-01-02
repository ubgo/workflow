package workflow

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// Host starts runs and talks to them; an engine implements it. It deals in
// bytes: Flow, Handle and Send do the typed encoding. It is sealed: only this
// module can name the type its Sealed method takes, so a new ability may be a
// new method.
type Host interface {
	// Sealed keeps every type outside this module from being a Host.
	Sealed(seal.Token)
	// Start creates a run. With the key of a run that has not ended it returns
	// that run's ref with ErrExists, or with ErrKeyConflict when the input is
	// another one. A Start with no error names the run: a ref without an ID is no
	// success.
	Start(ctx context.Context, req StartRequest) (RunRef, error)
	// Deliver keeps a signal. A second delivery with the same ID to the same
	// run is dropped, and returns nil too, for as long as the run remembers the
	// first (DeliveryID says how long). With an ID of journal.AnswerID it is an answer
	// to one wait, and refused with journal.ErrNotWaiting once the run waits elsewhere.
	// A ref with a Key and no ID is refused with ErrMisuse unless the key is
	// kept, as in Wait and Cancel: a later run may hold it by now.
	Deliver(ctx context.Context, to RunRef, d Delivery) error
	// Wait returns once the run is done, cancelled, failed or changed.
	Wait(ctx context.Context, ref RunRef) (Outcome, error)
	// Info says how a run stands now. A run nobody knows is ErrNotFound.
	Info(ctx context.Context, ref RunRef) (RunInfo, error)
	// Cancel ends a run. A ref with a Key and no ID names whichever run holds
	// the key now, so it is refused with ErrMisuse unless the key is kept.
	Cancel(ctx context.Context, ref RunRef) error
}

// Delivery is one signal on its way to a run, in bytes.
type Delivery struct {
	Signal  string // the signal's name
	Payload []byte // the JSON of the value, in any layout
	Writer  string // the Go type that built Payload
	ID      string // the delivery id; "": never dropped as a repeat
}

// StartRequest is one run to create, in bytes. Flow and Input are required.
type StartRequest struct {
	Flow     string            // the flow's name
	Version  int               // 0: the host pins the run to the flow's current version
	Input    []byte            // the canonical JSON of the input
	Writer   string            // the flow version and Go type that built Input
	Key      string            // "": the run is keyed by its own id
	KeepKey  bool              // the key stays taken after the run ended
	At       time.Time         // zero: now; to the end of the year 9999 (UTC)
	Queue    string            // "": the queue without a name; with Version 0 or FlowDefaults the flow's own
	Priority int               // a higher one is claimed first
	Labels   map[string]string // kept on the run, for search
	Source   string            // who started it ("webhook", "cli")
	Signal   *Delivery         // the first signal, kept in the same write
	Parent   RunRef            // the parent of a child run; taken only from a library start
	// Limits are the limit keys of the input, from the Flow value's LimitBy;
	// a host that has no body of the flow admits and skips by them.
	Limits []journal.LimitKey
	// FlowDefaults: the start comes from a Ref, which knows neither the queue of
	// its flow nor whether a limit has SkipWhenFull: the host takes both from the
	// flow row, for the version the run is pinned to. Version 0 does so anyway.
	FlowDefaults bool
}

// Outcome is how a run ended, in bytes.
type Outcome struct {
	Status RunStatus   // done, cancelled, failed or changed
	Output []byte      // when done: the plain JSON of the output
	Error  string      // when failed, changed or cancelled
	Code   string      // the error's codes, joined with "+"
	Type   []byte      // a registered error type, as JSON
	Call   string      // the key of the failed call the error came from, "" for none
	Codes  *ErrorCodes // the host's, to rebuild the error with; nil: the built-in ones alone
}

// StartOption is an option of Start. What it says is kept with the run, and no later call
// changes it: Engine.Move, ContinueAsNew and a reset keep the key, the queue, the priority
// and the labels, whatever a newer version of the flow says. [DefineOption] says which
// settings follow the code.
type StartOption interface{ startOpt(*StartRequest) error }

type startFunc func(*StartRequest) error

func (f startFunc) startOpt(r *StartRequest) error { return f(r) }

func setStart(set func(*StartRequest)) StartOption {
	return startFunc(func(r *StartRequest) error { set(r); return nil })
}

// Key names the run: while a run with this key has not ended, Start returns
// that run's handle and ErrExists, or ErrKeyConflict when the input differs:
// its handle names the run that holds the key just after, none when that is
// free by then. ErrKeyConflict matches ErrExists too, so ask for it first:
//
//	switch {
//	case errors.Is(err, workflow.ErrKeyConflict): // the key is taken by another request
//	case errors.Is(err, workflow.ErrExists): // this very request came before
//	}
//
// A failed run keeps its key, and so does every generation of a run that goes on with
// ContinueAsNew. 1 to 255 bytes of letters, digits, "/" and ". _ - : @ + =".
//
// Put only what the caller sent into the input. A price or a time that your handler
// adds makes the same request another input, and so an ErrKeyConflict: read it in a
// saved call of the flow.
func Key(k string) StartOption {
	return startFunc(func(r *StartRequest) error {
		r.Key = k
		return validRunKey("run key", k)
	})
}

// KeepKey keeps the key after the run ends, for the store's kept-keys window (90 days by
// default): a webhook redelivered next week does not start a second run: the second Start
// returns ErrExists with the handle of the first run, also when that one ended long ago, and
// ErrKeyConflict when the input differs. So a job that shall run again next month needs
// another key, with the month in it, and so does a new run for an order whose first one was
// cancelled: that one keeps the key too. A send by key needs KeepKey. The start that made
// the run decides: one that finds it there, with this option or without, changes nothing.
func KeepKey() StartOption { return setStart(func(r *StartRequest) { r.KeepKey = true }) }

// At delays the start until t, which may be as late as the end of the year 9999 (UTC):
// Start returns ErrMisuse for a later time, and for one before the year 0, on every
// backend alike. A run that is to start "never" is one that should not be started.
//
// It delays the first pass alone: a run that is reset, or goes on with ContinueAsNew, is
// due at once.
func At(t time.Time) StartOption {
	return startFunc(func(r *StartRequest) error {
		r.At = t
		return hostkit.CheckStartTime(t)
	})
}

// Priority orders due runs within a queue, higher first. A few values are meant, such as
// low, normal and urgent. With a value of its own for each run, such as an amount or a
// time, a claim on a SQL database asks for each value that a live run of the flow has in
// that queue. Other flows, and the flow's runs in other queues, are not slowed by it. A child of Call
// or Spawn has the priority of its parent. To give one child another, put it in the
// child's input and set StartRequest.Priority in an engine.InterceptStart: the Input it
// sees is plain JSON, also with a codec. The lowest is math.MinInt+1: Start returns
// ErrMisuse for math.MinInt, on every backend alike.
//
// It is fixed when the run is started: ContinueAsNew, a move to another version and a reset
// keep it. To move work up that waits already, start a second run for it with a higher one,
// and let the first of the two that begins take the work, such as by a row in a table of
// your own. The other finds the row and ends.
func Priority(p int) StartOption {
	return startFunc(func(r *StartRequest) error {
		r.Priority = p
		return hostkit.CheckPriority(p)
	})
}

// Labels are kept on the run for search, and read by interceptors. A name has at most
// 128 bytes and a value 1,000, both UTF-8 without a zero byte: Start returns ErrMisuse
// for others, on every backend alike. A longer text goes in the input. Given twice to one
// Start only the second counts, so a helper that adds labels puts them into the one map.
//
// They are fixed when the run is started. What changes while it works, such as its state,
// goes in a row of your own or in [Progress]. A child of [Call] or [Spawn] gets them too, so
// one query by a label finds a run with all below it.
func Labels(m map[string]string) StartOption {
	return startFunc(func(r *StartRequest) error {
		r.Labels = make(map[string]string, len(m))
		maps.Copy(r.Labels, m)
		return hostkit.CheckLabels(m)
	})
}

// WithSignal gives the run its first signal, in the write that creates it.
// When the key names a run that has not ended and was started with the same
// input, the signal goes to that run and Start returns ErrExists; when that run
// ends just then and its key is not kept, a new run gets the signal. When a kept
// key's run has ended, nothing is kept and Start returns ErrRunEnded, unless
// that run already has the DeliveryID.
//
// A Start inside a call, with no Key, that runs again finds the run it created with the
// signal, but not in a Run function after a reset: see [Flow.Start]. It succeeds also when
// that run has ended, or its history was pruned since. It returns ErrRunEnded only when the
// run has ended without this signal, which is so when the call now sends another value than
// in its earlier try.
//
// With another input Start returns ErrKeyConflict, and nobody got the signal. That error
// matches ErrExists too, so ask for it first: see [Key].
func WithSignal[T any](s Signal[T], v T, opts ...SendOption) StartOption {
	return startFunc(func(r *StartRequest) error {
		d, err := delivery(s, v, opts)
		r.Signal = &d
		return err
	})
}

// QueueOption is what Queue returns.
type QueueOption struct{ name string }

// Queue names which workers may run it: the default on Define, one run on
// Start and Call, the children on Spawn. The name has at most 128 bytes, UTF-8 without
// a zero byte; any other is ErrMisuse.
//
// It is fixed when the run is started. ContinueAsNew and a reset keep it, and so does a move
// to a version whose Define names another queue: some worker with the code of that version
// must serve the old queue too, or the run waits for ever. A child that a reset of its
// parent starts again stays in its queue as well. To move work that waits, let a worker of
// the new group serve the old queue beside its own (engine.Queues). Or let the flow take a
// signal, start its successor in the other queue with [Flow.Start] in a [Do], and end.
// Give it no [Key], or another: this run holds its own until it ends, so the start would find
// this very run.
func Queue(name string) QueueOption { return QueueOption{name: name} }

func (o QueueOption) defineOpt(s *flowSettings) { s.queue = o.name }
func (o QueueOption) startOpt(r *StartRequest) error {
	r.Queue = o.name
	return hostkit.CheckQueue(o.name)
}
func (o QueueOption) childOpt(s *childSettings) { s.queue = o.name }
func (o QueueOption) spawnOpt(s *childSettings) { s.queue = o.name }

// Start starts a run on a host and returns its handle. It does not wait for the
// run: Handle.Result does. With a flow made by Define no worker needs to be there
// yet: the run is kept, queued, until one that serves the flow comes. Only a Ref
// that names no version needs a worker to have been there before.
//
// A flow made by Define starts the run on its own version, also while workers of an
// older one still run, and whatever versions.SetCurrent (package engine/versions) says.
// To follow that setting, start through a Ref without a Version.
//
// To start a job from inside a flow without waiting for it, use Spawn with one
// input and Detach. If a person must be able to repair that job alone when it fails,
// start it in an action instead: see [Detach].
//
// Inside an action or a Run function, a start with no Key gets one made from the call and
// the input, and kept as with KeepKey: the call made again, by a retry or after a crash,
// finds the run it started. So does an action that a reset makes again with the same input.
// A Run function has a new key at each reset (see [CallKey]), so the start makes a second
// run then, which does all its work again: start a flow in a [Do], or give a [Key] with
// [KeepKey].
//
// One flow with one input is one run of a call. So a start that failed may be made again at
// once, also in a transaction begun anew: it never makes a second run. When Start gave this
// try the run before, it returns ErrExists, with the handle of that run, which also gets the
// signal of this start if it is another one. If you want two runs, or they differ in
// anything else, such as their signal, give each a [Key] with [KeepKey]. A flow's own Ctx is
// refused, since a start is not a saved call (use Spawn or Call); the one exception is a
// plain job's body.
func (fl Flow[In, Out]) Start(ctx context.Context, h Host, in In, opts ...StartOption) (Handle[Out], error) {
	cs, err := hostCall(ctx, "Start", true)
	if err != nil {
		return Handle[Out]{}, err
	}
	if err := fl.Err(); err != nil {
		return Handle[Out]{}, err
	}
	canon, err := canonical(in)
	if err != nil {
		return Handle[Out]{}, err
	}
	req := StartRequest{
		Flow:         fl.Name(),
		Version:      fl.Version(),
		Input:        canon,
		Writer:       writerOf[In](fl.Name(), fl.Version()),
		Queue:        fl.settings().queue,
		FlowDefaults: !fl.hasBody(),
	}
	if req.Limits, err = fl.LimitKeys(canon); err != nil {
		return Handle[Out]{}, err
	}
	for o := range given(opts) {
		if err := o.startOpt(&req); err != nil {
			return Handle[Out]{}, err
		}
	}
	made := cs != nil && req.Key == ""
	if made {
		if req.Key, err = cs.startKey(ctx, req.Flow, canon); err != nil {
			return Handle[Out]{}, err
		}
		req.KeepKey = true
		ctx = seal.WithStart(ctx, seal.Library(false).By(string(cs.run)), req.Flow, req.Key, req.Input) // the host takes this mark once, at entry
	}
	if cs != nil && req.Signal != nil && req.Signal.ID == "" { // the call run again never sends it twice
		if req.Signal.ID, err = cs.startSignalID(ctx, req.Flow, req.Key, *req.Signal); err != nil {
			return Handle[Out]{}, err
		}
	}
	ref, err := h.Start(ctx, req)
	if made && (err == nil || errors.Is(err, ErrExists) && !errors.Is(err, ErrKeyConflict)) {
		err = nil // the same start, made again by the same call
		if !cs.tookRun(req.Key, ref.ID) {
			err = fmt.Errorf("%w: this call already started run %s of flow %s with the same input: if you want two runs, give each a Key and KeepKey", ErrExists, ref.ID, req.Flow)
		}
	}
	return Handle[Out]{h: h, ref: ref}, err
}

// Attach rebuilds a typed handle from a stored ref. A ref of another flow is
// refused: every method of the handle returns ErrMisuse.
func (fl Flow[In, Out]) Attach(h Host, ref RunRef) Handle[Out] {
	out := Handle[Out]{h: h, ref: ref}
	switch {
	case fl.Err() != nil:
		out.err = fl.Err()
	case ref.Flow != "" && ref.Flow != fl.Name():
		out.err = fmt.Errorf("%w: the ref names a run of flow %s, not %s", ErrMisuse, ref.Flow, fl.Name())
	}
	out.ref.Flow = fl.Name()
	if ref.ID == "" {
		out.first = &firstAnswer{}
	}
	return out
}

// Handle is a started run with a typed result. A handle made from a key keeps
// to the run its first answer named, after another run took the key.
type Handle[Out any] struct {
	h     Host
	ref   RunRef
	err   error
	first *firstAnswer
}

type firstAnswer struct {
	mu sync.Mutex
	id RunID
}

// Ref is the run's ref, by id once the handle knows it.
func (h Handle[Out]) Ref() RunRef {
	if h.first != nil {
		h.first.mu.Lock()
		defer h.first.mu.Unlock()
		if h.first.id != "" {
			return RunRef{Flow: h.ref.Flow, ID: h.first.id}
		}
	}
	return h.ref
}

// target checks a host call and finds the run it reaches.
func (h Handle[Out]) target(ctx context.Context, what string) (RunRef, error) {
	if ref, err := h.named(ctx, what); err != nil || h.first == nil {
		return ref, err
	}
	h.first.mu.Lock()
	defer h.first.mu.Unlock()
	if h.first.id == "" {
		info, err := h.h.Info(ctx, h.ref)
		if err != nil {
			return RunRef{}, err
		}
		h.first.id = info.Ref.ID
	}
	return RunRef{Flow: h.ref.Flow, ID: h.first.id}, nil
}

// named is what the Handle was made from, once ctx may ask a host.
func (h Handle[Out]) named(ctx context.Context, what string) (RunRef, error) {
	if h.err != nil {
		return RunRef{}, h.err
	}
	if h.h == nil {
		return RunRef{}, fmt.Errorf("%w: %s on a Handle that names no run", ErrMisuse, what)
	}
	if _, err := hostCall(ctx, what, false); err != nil {
		return RunRef{}, err
	}
	return h.ref, nil
}

// Info describes the run.
func (h Handle[Out]) Info(ctx context.Context) (RunInfo, error) {
	ref, err := h.target(ctx, "Info")
	if err != nil {
		return RunInfo{}, err
	}
	return h.h.Info(ctx, ref)
}

// Cancel ends the run. A running run stops at its next chance and keeps its key until
// its pass has ended. Nothing it did is given back, and the body gets no chance to do
// it: for that, send a signal that the flow waits for, or cancel and use package
// undo. A Handle made from a key that has read nothing yet cancels by that key, which
// the host refuses with ErrMisuse unless the key is kept: a later run may hold it by
// now. Read Info first, and it names one run.
func (h Handle[Out]) Cancel(ctx context.Context) error {
	ref, err := h.named(ctx, "Cancel")
	if err != nil {
		return err
	}
	if h.first != nil {
		h.first.mu.Lock()
		if h.first.id != "" {
			ref = RunRef{Flow: h.ref.Flow, ID: h.first.id}
		}
		h.first.mu.Unlock()
	}
	return h.h.Cancel(ctx, ref)
}

// Result waits until the run is done, cancelled, failed or changed, and returns its output
// or a *RunError. A failed or changed run has not ended, but Result does not block for days
// on an operator; Final does. Any other error says nothing of what the run did, and
// IsPermanent is false for it, whoever marked it.
//
// It reads an output leniently, so that a web server one release behind or ahead keeps
// working: a field the saved output lacks is its zero, also one with the tag
// `workflow:"required"`. Where a zero would do harm, look at it before you act on it.
func (h Handle[Out]) Result(ctx context.Context) (Out, error) {
	var zero Out
	ref, err := h.target(ctx, "Result")
	var o Outcome
	if err == nil {
		o, err = h.h.Wait(ctx, ref)
	}
	if err != nil {
		return zero, untold(hostkit.WhyEnded(context.Cause(ctx), err, ErrNotFound, ErrRunEnded, ErrMisuse, ErrUnsupported, ErrDecode))
	}
	out, err := decodeOutcome[Out](ref, o)
	return out, untold(err)
}

// finalPoll is how often Final asks again about a run that waits for an
// operator.
const finalPoll = time.Second

// Final waits until the run has ended, done or cancelled, through any resume or reset. It
// sets no limit of its own, so a run that nobody repairs keeps it until ctx ends. A *RunError
// says that the run was cancelled. Any other error is returned at once and does not mean that
// the run ended: after a lost connection to the database, for example, call Final again. It
// reads the output as Result does, and IsPermanent is false for an error that is no
// *RunError.
func (h Handle[Out]) Final(ctx context.Context) (Out, error) {
	for {
		out, err := h.Result(ctx)
		var re *RunError
		if !errors.As(err, &re) || !re.Resumable {
			return out, err
		}
		select {
		case <-ctx.Done():
			return out, untold(context.Cause(ctx))
		case <-time.After(finalPoll):
		}
	}
}

// decodeOutcome decodes how a run ended. A handle reads an output leniently, with
// no required fields: a web tier one release behind keeps working.
func decodeOutcome[Out any](ref RunRef, o Outcome) (Out, error) {
	var out Out
	if o.Status == StatusDone {
		if err := unmarshal(o.Output, &out); err != nil {
			return out, decodeError("the run's output", "", fmt.Sprintf("%T", out), err)
		}
		return out, nil
	}
	return out, runError(o.Codes, ref, o.Status, o.Error, o.Code, o.Type, o.Call)
}

// Hooks, CallInfo, CallResult, Observer and Observed are how a host watches
// what a flow does: Hooks run before and after every try that really runs
// (a Before may add values to the try's ctx and never refuses, delays or fails it),
// an Observer sees every record as it is saved and every change of a run's status.
// The types are those of the package journal, under shorter names.
type (
	Hooks      = journal.Hooks
	CallInfo   = journal.CallInfo
	CallResult = journal.CallResult
	Observer   = journal.Observer
	Observed   = journal.Observed
)

// StartInterceptor wraps every Start of a host: it may refuse, add labels or a
// source, or pass the request on with next. Several run in order. To refuse, it returns an
// error. With no run id and no error a start that reached next counts as it went there, and
// one that did not is ErrMisuse.
type StartInterceptor func(ctx context.Context, req StartRequest, next func(context.Context, StartRequest) (RunRef, error)) (RunRef, error)

// Origin says who made a start. The zero Origin is that of an outside caller.
type Origin struct{ of seal.Origin }

// FromLibrary reports whether the library made the start itself: a child of a
// Call or a Spawn, the tick of a schedule, or a start inside a call.
func (o Origin) FromLibrary() bool { return o.of.FromLibrary() }

// Dry reports whether the start belongs to a dry run, whose actions are not
// called.
func (o Origin) Dry() bool { return o.of.Dry() }

// StartOrigin is the Origin of the start that a StartInterceptor is handed. Use
// it to treat a start of the library and one of your own code differently.
//
// The host takes the origin once, when the start enters it, and gives it to
// each interceptor through ctx. Nothing can set it, and a ctx that an
// interceptor saved or built changes nothing of what the host writes. With a
// ctx from outside an interceptor it is the zero Origin.
func StartOrigin(ctx context.Context) Origin { return Origin{seal.OriginOf(ctx)} }

// RunID names one run.
type RunID = journal.RunID

// RunStatus is where a run is. It is a typed string, so a misspelt status
// does not compile, and a call's status never compiles in its place.
type RunStatus = journal.RunStatus

// The statuses of a run. A failed or changed run has not ended: it waits for an
// operator, who has three ways. Reset makes a call again that failed for good, as
// after an outage. Resume goes on with all that was saved, the failure of a call
// too: it is for a changed run, or after a fix of the flow's own code. Cancel ends
// the run. A failed or changed child does not wait that long: when its parent ends,
// it is cancelled, unless it is detached (see [Group.Done]).
const (
	StatusQueued    = journal.RunQueued
	StatusRunning   = journal.RunRunning
	StatusWaiting   = journal.RunWaiting
	StatusDone      = journal.RunDone
	StatusFailed    = journal.RunFailed
	StatusChanged   = journal.RunChanged
	StatusCancelled = journal.RunCancelled
)

// RunRef addresses a run by id, or by flow name and key. Those of [Flow.Key] and
// [Group.Child] have a Flow and a Key and no ID, so an empty ID does not say that there is
// no run. A ref with neither is refused with ErrMisuse.
type RunRef struct {
	Flow string `json:"flow,omitempty"` // needed with a Key
	ID   RunID  `json:"id,omitempty"`   // names the run whatever Flow and Key say
	Key  string `json:"key,omitempty"`  // names the run that holds it now
}

// String is the run's id, or its flow and key.
func (r RunRef) String() string {
	switch {
	case r.ID != "":
		return string(r.ID)
	case r.Key != "":
		return r.Flow + " " + r.Key
	}
	return "(no run)"
}

// RunInfo describes a run. Info fills only the fields marked body, which are
// fixed within a generation; Handle.Info fills them all. The history of a run, with
// its calls, the signals it has kept and the attempts that resets ended, is
// engine/history.Read.
//
// It has no text of the error a run failed with: Handle.Result returns that, at
// once for a run that stopped.
//
// WaitingFor is text for operators, not for customers and not to be parsed: a
// child is named in it by its key. A wait for the children of a Spawn stands there as a
// signal of the library, "signal ~group/..." for Done and "signal ~ended/..." for Ended,
// with the key of the Spawn at its end. For the child's own RunInfo take its id from the
// Children of history.Read, and Attach the child's flow to it.
//
// Tick is the planned time of the schedule tick the run stands for, also when the
// run starts late. Of the ticks that [FireOnce] makes one run for, it is the newest.
// A run that an operator triggered has the moment of the trigger: no planned time,
// so do not count on it to be a time of the schedule.
type RunInfo struct {
	Ref        RunRef            // body
	Flow       string            // body
	Version    int               // body: the version the current generation started on
	Tick       time.Time         // body: the schedule tick that started it, in UTC; zero when no schedule did
	Labels     map[string]string // body
	Generation int               // body: 1 as created, one more at each ContinueAsNew
	PrevPin    int               // body: the version the generation before was pinned to; 0 in generation 1. No ground to convert: see ContinueFrom
	Instance   string            // the current generation's instance id, the base of its keys
	Attempt    int               // 1 as created, one more at each reset
	Pin        int               // the version the run is pinned to
	Status     RunStatus         // where the run is
	WaitingFor string            // "signal approval", "retry 3 of 5 at 10:42", "child ...", "a slot of limit account:7"
	NextAt     time.Time         // its next due time
	Records    int               // saved records of the current attempt
	// Progress is the JSON of the last value the body published with Progress, as of
	// the last pass that ended; nil also when the codec cannot open it.
	Progress []byte
	Created  time.Time // when it was started, also when its first pass came later
	Ended    time.Time // zero while it has not ended
}

// RunError is what Result and RunInline return for a run that did not end
// done.
type RunError struct {
	Ref    RunRef    // the run
	Status RunStatus // failed, changed, cancelled, or waiting (RunInline only)
	// Resumable is true for a failed or changed run: it has not ended, and waits
	// for an operator. When Call names a failed call, Reset makes that call again;
	// Resume alone would fail the run on it once more. Resume is for a run whose
	// code was at fault, and is fixed. A waiting run (RunInline only) has
	// not ended either, but needs no operator: run it again.
	Resumable bool
	// Err is the flow's error with its codes. A cancelled run's matches ErrCancelled, and
	// ErrTimeout too when its whole-run Timeout ended it. It is as it was when the run stopped:
	// "may still stand: charge#0" stays in it after undo.Run gave that back, so ask undo.Plan
	// before you pay or give back.
	Err error
	// Call is the key of the failed call that ended the run ("charge#0"), ""
	// when the flow's own error or a panic did. It is read from the saved error,
	// never from its text.
	Call string
	// Code is Err's codes, joined with "+".
	Code string
}

// FromCall reports whether a failed call ended the run.
func (e *RunError) FromCall() bool { return e.Call != "" }

// Error is the flow's own error text.
func (e *RunError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("workflow: run %s %s", e.Ref, e.Status)
	}
	return e.Err.Error()
}

// Unwrap returns the flow's error.
func (e *RunError) Unwrap() error { return e.Err }

// Waiting is what a parked run waits for, as RunInline's Answers sees it.
type Waiting struct {
	Run    RunRef    // the run that waits
	Key    string    // the wait's key, "approval#0"
	Signal string    // the signal it waits for
	Event  string    // the latest Event's message: what to show a person
	Until  time.Time // its deadline; zero: none
}
