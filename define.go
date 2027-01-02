package workflow

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Flow binds a name to a function with typed input and output. Make one with
// Define, or with Ref for a flow another program defines.
type Flow[In, Out any] struct {
	d      *definition[In, Out]
	limits []limit[In]
}

type definition[In, Out any] struct {
	flowSettings
	fn func(Ctx, In) (Out, error)
}

// flowSettings is everything Define was told but the function and the limits.
type flowSettings struct {
	name       string
	version    int
	versionSet bool
	upgrade    int
	carry      int // ContinueFrom
	accepts    []SignalInfo
	retry      RetryPolicy
	jobRetry   RetryPolicy
	queue      string
	timeout    time.Duration
	bad        error
}

// SignalInfo is one signal a flow accepts.
type SignalInfo struct {
	Name string       // as NewSignal was given it
	Type reflect.Type // of the signal's value
}

// DefineOption is an option of Define and Ref. Nothing of it is saved with a run but the
// version and, when the start names none, the [Queue]. All else ([Retry], [JobRetry],
// [Timeout], [Accepts], [Flow.LimitBy]) is read from the body that runs the run, at each pass.
// So a changed value counts for the runs that are under way too, from their next pass: once
// a deploy has it under their version, and after Engine.Move or a generation that
// [ContinueFrom] brought to a newer version, as that version has it. A time that the run
// waits for already is saved and does not move: the next try of a call, and the end of a
// Timeout. A shorter Timeout reaches such a run only when something else wakes it.
type DefineOption interface{ defineOpt(*flowSettings) }

type defineFunc func(*flowSettings)

func (f defineFunc) defineOpt(s *flowSettings) { f(s) }

// Version is the body's version, 1 when not given. A run is pinned to the
// version that started it: raise it for any change to the calls a flow makes,
// and keep the old body registered until its runs are gone, or let the new body
// serve them too, with UpgradeFrom.
//
// Two versions are two values of Define with one name, both given to the worker. Their input
// types may differ: each run reads its saved input as the type of the body that runs it.
// With [ContinueFrom] or [UpgradeFrom] a field that changes its type needs a new name.
//
// A run that goes on with ContinueAsNew can take a later version at that moment alone, and
// only with ContinueFrom: so let it do its long waits before that call.
func Version(n int) DefineOption {
	return defineFunc(func(s *flowSettings) { s.version, s.versionSet = n, true })
}

// UpgradeFrom lets this body also run the runs pinned to versions n and up,
// below its own, that have no body of their own. It keeps their old path with
// a branch on Info(ctx).Version. The pin does not move, so a rollback serves
// them again. A run that Engine.Move moved back to an older version still has
// the version it started on in Info, so the branch takes the wrong way for it:
// keep the body of that older version until such runs are gone.
func UpgradeFrom(n int) DefineOption {
	return defineFunc(func(s *flowSettings) { s.upgrade = n })
}

// ContinueFrom lets the next ContinueAsNew generation of a run pinned to version n or later,
// below this body's, start on this body. Without it a generation keeps its run's pin. The
// body converts older state when Info(ctx).Version is its own version and the state itself
// says that it is old, such as by a field that the new form leaves empty. A field of the old
// state that the new type no longer has is dropped without an error, so keep it in the type
// for as long as such a state may come.
//
// A field whose type changes needs a new name, beside the old one. A state that this body
// cannot read, such as a text where the new type has a list, stops the run as changed when
// its next generation starts, and so each run of the flow in turn. Nothing is lost: correct
// the type, and reset each from journal.FromBody, since it made no call to resume over.
// workflowtest.Replay and the tool workflowvet find such a field before the deploy.
//
// The next generation gets its version at the moment of ContinueAsNew, also when it first
// waits for weeks. One that began a day before the deploy keeps the old version to its end,
// and a body that asks for Info(ctx).Version follows the old rules until then.
// So let a price that holds from a date on follow from that date and not from the version.
//
// Info(ctx).PrevPin is no ground to convert. With UpgradeFrom this body also finishes a
// generation that the old version began, and both that one and the next have the old pin
// before them: the state would be converted twice. After Engine.Move the next one has the
// new pin before it, and its state is still old.
func ContinueFrom(n int) DefineOption {
	return defineFunc(func(s *flowSettings) { s.carry = n })
}

// Named is a Signal of any payload type. It is sealed, so Accepts of anything
// else with a name does not compile.
type Named interface {
	// Name is the signal's name, as NewSignal was given it.
	Name() string
	payloadType() reflect.Type
}

// Accepts lists the signals the flow waits for, and binds the payload type of
// each: a Send of another one is refused, and so is a Wait that reads one as
// another type.
func Accepts(signals ...Named) DefineOption {
	return defineFunc(func(s *flowSettings) {
		for _, sig := range signals {
			if sig == nil {
				s.refuse(fmt.Errorf("%w: flow %s: Accepts of a nil signal", ErrMisuse, s.name))
				continue
			}
			info := SignalInfo{Name: sig.Name(), Type: sig.payloadType()}
			if err := validID("signal name", info.Name); err != nil {
				s.refuse(err)
				continue
			}
			i := slices.IndexFunc(s.accepts, func(a SignalInfo) bool { return a.Name == info.Name })
			if i < 0 {
				s.accepts = append(s.accepts, info)
			} else if s.accepts[i].Type != info.Type {
				s.refuse(fmt.Errorf("%w: signal %s is accepted as %s and as %s", ErrMisuse, info.Name, s.accepts[i].Type, info.Type))
			}
		}
	})
}

// JobRetry retries a plain job's whole body, while it has saved no record
// that runs or waits. The first such call makes the body a flow, whose error
// ends the run.
func JobRetry(p RetryPolicy) DefineOption {
	return defineFunc(func(s *flowSettings) { s.jobRetry = p })
}

func (s *flowSettings) refuse(err error) {
	if s.bad == nil {
		s.bad = err
	}
}

// Define makes a flow. The name is permanent: history, keys and schedules use
// it. It follows the id rules: 1 to 128 bytes of letters, digits and
// ". _ - : @ + =". A mistake Define finds is held in Err, and every host
// refuses the flow.
func Define[In, Out any](name string, fn func(ctx Ctx, in In) (Out, error), opts ...DefineOption) Flow[In, Out] {
	fl := Ref[In, Out](name, opts...)
	if fl.d.version == 0 && !fl.d.versionSet {
		fl.d.version = 1
	}
	if fn == nil {
		fl.d.refuse(fmt.Errorf("%w: flow %s is defined with no function (Ref names a flow of another program)", ErrMisuse, name))
	}
	fl.d.fn = fn
	fl.d.check()
	return fl
}

// Ref is a typed reference to a flow another program defines, or to a flow
// from inside its own body. It starts and addresses runs, and works in Call
// and Spawn; a worker refuses to register it. A run started through a Ref is
// pinned to the flow's current version, unless the Ref names one with Version.
//
// A Ref that names no version needs a worker that has served the flow once on
// this storage; before that its Start returns ErrUnsupported. The limits, the
// queue and the retries are those of the flow's own code: do not repeat them on
// the Ref.
func Ref[In, Out any](name string, opts ...DefineOption) Flow[In, Out] {
	d := &definition[In, Out]{flowSettings: flowSettings{name: name}}
	for o := range given(opts) {
		o.defineOpt(&d.flowSettings)
	}
	d.check()
	types := []reflect.Type{reflect.TypeFor[In](), reflect.TypeFor[Out]()}
	for _, a := range d.accepts {
		types = append(types, a.Type)
	}
	for _, t := range types {
		if err := plainTags(t); err != nil {
			d.refuse(fmt.Errorf("flow %s: %w", name, err))
		}
	}
	return Flow[In, Out]{d: d}
}

func (s *flowSettings) check() {
	if err := validID("flow name", s.name); err != nil {
		s.refuse(err)
	}
	if s.versionSet && s.version < 1 {
		s.refuse(fmt.Errorf("%w: flow %s: Version(%d): a version is 1 or more", ErrMisuse, s.name, s.version))
		return
	}
	if err := s.retry.check(); err != nil {
		s.refuse(fmt.Errorf("flow %s: Retry: %w", s.name, err))
	}
	if err := s.jobRetry.check(); err != nil {
		s.refuse(fmt.Errorf("flow %s: JobRetry: %w", s.name, err))
	}
	if err := hostkit.CheckQueue(s.queue); err != nil {
		s.refuse(fmt.Errorf("flow %s: Queue: %w", s.name, err))
	}
	if s.timeout < 0 {
		s.refuse(fmt.Errorf("%w: flow %s: Timeout(%v): every run would be over before it began; 0 is no limit", ErrMisuse, s.name, s.timeout))
	}
	older := func(what string, n int) {
		if n != 0 && (n < 1 || n >= max(s.version, 1)) {
			s.refuse(fmt.Errorf("%w: flow %s: %s(%d) on version %d: it must be 1 or more and below the version", ErrMisuse, s.name, what, n, max(s.version, 1)))
		}
	}
	older("UpgradeFrom", s.upgrade)
	older("ContinueFrom", s.carry)
}

// settings are a flow's; the zero Flow's carry errUndefined.
func (fl Flow[In, Out]) settings() flowSettings {
	if fl.d == nil {
		return flowSettings{bad: errUndefined}
	}
	return fl.d.flowSettings
}

// Name is the flow's name.
func (fl Flow[In, Out]) Name() string { return fl.settings().name }

// Version is the body's version; 0 for a Ref that names none.
func (fl Flow[In, Out]) Version() int { return fl.settings().version }

// UpgradeFrom is the lowest older version whose runs this body takes; 0: none.
func (fl Flow[In, Out]) UpgradeFrom() int { return fl.settings().upgrade }

// ContinueFrom is the lowest older version whose next generations may start on
// this body; 0: none.
func (fl Flow[In, Out]) ContinueFrom() int { return fl.settings().carry }

// RetryPolicy is the default policy of the flow's calls.
func (fl Flow[In, Out]) RetryPolicy() RetryPolicy { return fl.settings().retry }

// JobRetry is the policy of a plain job's whole body.
func (fl Flow[In, Out]) JobRetry() RetryPolicy { return fl.settings().jobRetry }

// Accepts lists the signals the flow waits for.
func (fl Flow[In, Out]) Accepts() []SignalInfo { return slices.Clone(fl.settings().accepts) }

// Err is the mistake Define found, or nil. A flow that has one never runs.
func (fl Flow[In, Out]) Err() error { return fl.settings().bad }

func (fl Flow[In, Out]) definition() flowSettings { return fl.settings() }

// hasBody reports whether the flow has a function: a Ref has none.
func (fl Flow[In, Out]) hasBody() bool { return fl.d != nil && fl.d.fn != nil }

// Key addresses the run of this flow that holds a key.
func (fl Flow[In, Out]) Key(key string) RunRef { return RunRef{Flow: fl.Name(), Key: key} }

// Definition is the type-erased side of a Flow, which a worker registers. It
// is sealed: only Define makes one.
type Definition interface {
	definition() flowSettings
	// Name is the flow's name, which its runs are saved under.
	Name() string
	// Err is what is wrong with the definition, nil when nothing is. A host
	// refuses the flow with it.
	Err() error
	// Version is the version new runs start on, 0 for a Ref that names none.
	Version() int
	// UpgradeFrom is the oldest older version whose runs this body takes; 0: none.
	UpgradeFrom() int
	// ContinueFrom is the oldest older version whose next generations may start
	// on this body; 0: none.
	ContinueFrom() int
	// RetryPolicy is how a failed call is tried again when it says nothing itself.
	RetryPolicy() RetryPolicy
	// JobRetry is how a plain job, a body with no saved call, is tried again.
	JobRetry() RetryPolicy
	// Accepts lists the signals the flow may be sent.
	Accepts() []SignalInfo
	// LimitKeys is for hosts: the limits a run of this input holds, in the order
	// they were chained. The input is a run's plain canonical input.
	LimitKeys(input []byte) ([]journal.LimitKey, error)
	// CheckInput is for hosts: it reports an input, in plain JSON, that this
	// body could not read. A host asks before it keeps the input.
	CheckInput(input []byte) error
	// CheckSignal is for hosts: it reports a signal the flow does not accept, or
	// a payload, in plain JSON, that the signal's type could not read. A host
	// asks before it keeps the signal.
	CheckSignal(name string, payload []byte) error
	// Pass is for hosts: it runs one pass of the flow over a journal.
	Pass(ctx context.Context, p journal.PassRequest) journal.PassResult
}

// CheckInput is for hosts, which ask it before they keep an input: it reports
// one, in plain JSON, that this body could not read. To run a flow use Start or
// RunInline.
func (fl Flow[In, Out]) CheckInput(input []byte) error {
	var in In
	if err := decodeSaved(input, &in); err != nil {
		return decodeError("the run's input", "", writerOf[In](fl.Name(), fl.Version()), err)
	}
	return nil
}

// CheckSignal is for hosts, which ask it before they keep a signal: it reports
// one that the flow does not accept (ErrUnknownSignal) or whose payload, in
// plain JSON, its type could not read. To send a signal use Send.
func (fl Flow[In, Out]) CheckSignal(name string, payload []byte) error {
	for _, s := range fl.settings().accepts {
		if s.Name != name {
			continue
		}
		if err := decodeSaved(payload, reflect.New(s.Type).Interface()); err != nil {
			return decodeError("signal "+name, "", s.Type.String(), err)
		}
		return nil
	}
	return fmt.Errorf("%w: flow %s, signal %s", ErrUnknownSignal, fl.Name(), name)
}

// ContinueAsNew ends this generation of the run and starts the next one with this
// input: the same run, ref and key, an empty history, and every kept signal no
// wait took. Children that this generation started and that are still at work are
// cancelled, unless they have Detach: wait for them first. A detached child that failed
// is reset alone from then on, since no reset of this run reaches it. It acts like a return:
// it never comes back to the body, the pass waits for its branches, and a body
// that calls it before every saved call was reached stops as changed. fl is the
// running flow, or a [Ref] of it; its version chooses nothing, since the next
// generation keeps the run's pin unless a newer body opts in with ContinueFrom.
//
// The body of a flow in a package variable cannot use that variable, so it writes
//
//	return out, workflow.Ref[In, Out]("car").ContinueAsNew(ctx, next)
//
// Each pass reads the whole history of the generation, so do it after some hundred
// records: a call, a wait and a signal are one each. Count the rounds of the loop, since
// the body does not see the number of records. At 2,000 records or 4 MiB the page of the
// run warns. At engine.History (20,000 unless you set it) the run fails: that limit counts
// the calls and the waits, and not the signals.
//
// Wait first and go on then, not the other way round. The next generation gets its version
// at this moment, also when it begins with a wait of a year: a deploy in that year reaches it
// only a generation later. So a flow that charges each January charges, sleeps until the next
// one and then goes on as new.
//
// It returns an error only for misuse: a call in a Go branch, another flow, an
// input that does not encode, or one that the running flow could not read, such as one
// without a value that is `workflow:"required"`. The run fails then, still in this
// generation, and can be reset. This holds also when a newer body would take it over with
// ContinueFrom: without that one the run stays with the version it has.
func (fl Flow[In, Out]) ContinueAsNew(ctx Ctx, in In) error {
	sc, err := scopeOf(ctx)
	if err != nil {
		return err
	}
	p := sc.p
	if p.fault.Load() != nil || p.unwinding(sc) { // in a defer of a run that is stopping
		return p.halt(nil)
	}
	if err := sc.checkGoroutine(); err != nil {
		return err
	}
	if err := sc.checkBusy(); err != nil {
		return err
	}
	switch {
	case fl.Err() != nil:
		return p.halt(fl.Err())
	case sc.branch:
		return p.halt(fmt.Errorf("%w: ContinueAsNew inside a Go branch", ErrMisuse))
	case fl.Name() != p.flow:
		return p.halt(fmt.Errorf("%w: ContinueAsNew of flow %s inside a run of flow %s", ErrMisuse, fl.Name(), p.flow))
	}
	if err := p.becomeFlow("ContinueAsNew"); err != nil {
		return err
	}
	canon, err := canonical(in)
	if err != nil {
		return p.halt(err)
	}
	// Refused here the run can still be reset: the next generation could only fail, with
	// this input for ever. The code that runs is asked, also when fl is a Ref: whether a
	// newer one takes over (ContinueFrom) is known only once the generation is saved.
	if err := p.checkInput(canon); err != nil {
		return p.halt(fmt.Errorf("%w: ContinueAsNew: the next generation could not read its input: %w", ErrMisuse, err))
	}
	if _, err := p.limitKeys(canon); hostkit.IsLimitKeyError(err) {
		return p.halt(err)
	}
	h, err := hashUnder(p.store, p.codec, p.run.KeyHash, canon)
	if err != nil {
		return p.halt(p.interruptedOr(err))
	}
	saved, err := p.seal("", journal.PayloadInput, canon, 0)
	if err != nil {
		return p.halt(p.interruptedOr(err))
	}
	p.mu.Lock()
	sc.down = true
	p.ending.next = &journal.Continue{
		Input:    saved,
		Codec:    p.codec.Name(),
		Writer:   writerOf[In](fl.Name(), fl.Version()),
		Instance: generationInstance(p.run.FirstInstance, p.run.Generation+1, h),
	}
	p.mu.Unlock()
	return p.halt(nil)
}

// Pass is for hosts: it runs one pass of the flow over a journal. To run a flow
// use Start or RunInline.
func (fl Flow[In, Out]) Pass(ctx context.Context, req journal.PassRequest) journal.PassResult {
	s := fl.settings()
	p := newPass(ctx, req, s)
	p.writer, p.limitKeys, p.checkInput = writerOf[Out](s.name, s.version), fl.LimitKeys, fl.CheckInput
	switch {
	case s.bad != nil:
		return p.ending.refused(s.bad)
	case fl.d.fn == nil:
		return p.ending.refused(fmt.Errorf("%w: %s is a Ref to a flow another program defines", ErrMisuse, s.name))
	case req.DryRun != req.Begun.Dry:
		return p.ending.refused(fmt.Errorf("%w: run %s and a pass with DryRun %v: a rehearsal is a run of its own", ErrMisuse, req.Run, req.DryRun))
	}
	var in In
	if err := p.open(req.Begun.Codec, "", journal.PayloadInput, req.Begun.Input, &in); err != nil {
		return p.ending.refused(p.unreadable(err, decodeError("the run's input", req.Begun.Writer, writerOf[In](s.name, s.version), err)))
	}
	return p.do(func(c Ctx) ([]byte, error) {
		out, err := fl.d.fn(c, in)
		if err != nil {
			return nil, err
		}
		b, err := encodeResult(out)
		if err != nil {
			return nil, unsavedError{fmt.Errorf("the output of %s: %w", s.name, err)}
		}
		return b, nil
	})
}

// limit is one LimitBy: how many runs may hold a key at once.
type limit[In any] struct {
	max int
	key func(In) string
	limitSettings
}

type limitSettings struct{ release, skip bool }

// LimitOption is an option of LimitBy.
type LimitOption interface{ limitOpt(*limitSettings) }

type limitFunc func(*limitSettings)

func (f limitFunc) limitOpt(s *limitSettings) { f(s) }

// ReleaseWhileWaiting gives the slot back while the run waits: a sleep, a
// signal, a child, a retry backoff, a snooze. By default the slot is held to
// the end of the run, so a few runs that are tried again for days stop all others. With it
// each try needs a slot again: give the Retry an Until much longer than the queue.
func ReleaseWhileWaiting() LimitOption {
	return limitFunc(func(s *limitSettings) { s.release = true })
}

// SkipWhenFull creates no run when the limit is full: Start returns
// ErrSkipped. By default the run is queued. Queued runs count as well, also one that is
// due next month (At) and those of a paused flow. The limit is the max that this program
// gives LimitBy, or the number of Engine.SetLimit or engine.MaxOf when there is one.
//
// Only a Start is skipped. The run of a schedule's tick and a child of Call or Spawn
// wait in the queue all the same: for a schedule use [SkipIfRunning]. The run of a tick
// counts for a Start only once a worker took it, and not while it is still queued before that.
func SkipWhenFull() LimitOption { return limitFunc(func(s *limitSettings) { s.skip = true }) }

// LimitBy returns a copy of the flow with a concurrency limit: at most max runs
// hold the slot named by key(in). Limits may be chained; two with one key are one
// limit, with the smaller maximum. A key is shared by every flow that computes the
// same string; a fixed one is a function that returns a constant. A flow that
// Calls itself under its own limit needs ReleaseWhileWaiting, or the child waits
// for its parent's slot for ever.
//
// A store keeps the key as readable text, under an encrypting codec too, and may keep
// it after its runs are deleted: use an id, never an email address.
//
// An empty key is refused with ErrMisuse, where the run is started or, for a tick of a
// schedule and a generation that code without the function began, by the run itself, which
// fails and says so. For work that has no key of its own, such as the order of a guest,
// let key return an id of that work. RunInline has no limits, and refuses such a key too,
// so that a test finds it.
//
// Key and max follow the code and the input. A run that goes on with ContinueAsNew or is
// moved to another version has the keys that its new input and its new code give, and gives
// back the others. With Engine.SetLimit the maximum is the one that was set there. After a
// release that changes max, the new one counts from the next run of the key that is let in, or
// that a start with SkipWhenFull makes. Runs that wait for the key already go on by it from
// then, so a quiet key keeps them waiting until a run of it is started or ends.
//
// For at most n a day, as of a depot that fetches four parcels: LimitBy(n), without
// ReleaseWhileWaiting, and the run does its work and then sleeps until the day is over. A
// run that sleeps keeps its slot. One that fails gives it back at once.
//
// A run that ended, failed or stopped as changed gives its slot back: the next
// one goes on, also when the failed run is resumed later, which then waits its
// turn. So do not count places with it that stay taken when the run fails, such as the
// shelves of a store or the seats of a room: one bad deploy stops all their runs as
// changed, and as many others are let in. Such a place is a row in a table of your own,
// which a saved call takes and another one frees. Example_placesInATable of package engine
// shows it, with a signal to the run that waits for a place.
//
// A start through a Ref obeys the limit too: the worker that takes the run
// reads it from the flow's code.
//
// The runs of one flow and version that wait for a key get a free slot by [Priority], and
// then in the order they were due; between two flows with the same key there is no order.
// A worker takes up to its Slots runs at once, 10 by default, and those ask for the key
// side by side, so among them a lower priority may come first. Where that matters, give
// the flow a [Queue] and one worker of its own, in one process. How many Slots that worker
// may have depends on what a run does with its place while it waits:
//
//   - It gives the place back (ReleaseWhileWaiting), or never waits, not for a child or for
//     the next try of a call either: no more Slots than max.
//   - It keeps the place, as the one open payout of a seller does while a person looks at it: one Slot, and no
//     ReleaseWhileWaiting. A waiting run keeps the key and not the worker's Slot, so the next
//     run asks, and with one Slot the runs ask one after the other. Long work of one then
//     holds up all the others: put it in a child with a queue of its own.
//
// With such a worker in two processes, as for a moment in a deploy, there are still never
// more than max, but a lower priority may come first again.
//
// What package undo gives back takes no slot. To count that too, call undo.Run in an action
// of a flow with the limit: see "Encrypted payloads and limits" in that package.
//
// It counts runs, not calls. To limit the calls to one service, put the Do in a
// small flow of its own, give that flow the limit, with ReleaseWhileWaiting when its
// Retry is long, and Call it. The action must then obey its context: one that goes
// on after its Timeout is counted no more.
//
// For many such calls side by side, [Spawn] that small flow: a branch of [Go] cannot
// Call. The calls that give the work back go to the same service, so give their flow the
// same key. No [Compensating] can link them to a Spawn, so they send the provider a key
// made from the id of the work, and package undo is told of both in undo.Skip.
// Example_limitedAndGivenBack of package engine has all of it.
func (fl Flow[In, Out]) LimitBy(max int, key func(In) string, opts ...LimitOption) Flow[In, Out] {
	l := limit[In]{max: max, key: key}
	for o := range given(opts) {
		o.limitOpt(&l.limitSettings)
	}
	if fl.d == nil {
		return fl
	}
	d := *fl.d
	if max < 1 || key == nil {
		d.refuse(fmt.Errorf("%w: flow %s: LimitBy needs a maximum of 1 or more and a key function", ErrMisuse, d.name))
	}
	fl.d = &d
	fl.limits = append(append([]limit[In]{}, fl.limits...), l)
	return fl
}

// skipsWhenFull reports whether a limit of the flow has SkipWhenFull: a
// host reads it as one of the flow's start settings.
func (fl Flow[In, Out]) skipsWhenFull() bool {
	for _, l := range fl.limits {
		if l.skip {
			return true
		}
	}
	return false
}

// LimitKeys is for hosts: the limits a run of this input holds. A key may not start
// with "~": those are the library's own slots. Nor may it be empty, or anything but UTF-8
// without a zero byte.
func (fl Flow[In, Out]) LimitKeys(input []byte) ([]journal.LimitKey, error) {
	if len(fl.limits) == 0 {
		return nil, nil
	}
	var in In
	if err := decodeSaved(input, &in); err != nil {
		return nil, decodeError("the run's input", "", writerOf[In](fl.Name(), fl.Version()), err)
	}
	out := make([]journal.LimitKey, 0, len(fl.limits))
	for _, l := range fl.limits {
		k, err := l.keyOf(in)
		if err != nil {
			return nil, &hostkit.LimitKeyError{Err: fmt.Errorf("%w: flow %s: %w", ErrMisuse, fl.Name(), err)}
		}
		if err := hostkit.CheckLimitKey(k); err != nil {
			return nil, fmt.Errorf("flow %s: %w", fl.Name(), err)
		}
		out = addLimit(out, journal.LimitKey{Key: k, Max: l.max, ReleaseWhileWaiting: l.release, SkipWhenFull: l.skip})
	}
	return out, nil
}

// addLimit adds a limit to those of a run. Two with one key are one limit that keeps
// what both promise: a run takes one slot of a key, and a store saves one maximum.
func addLimit(to []journal.LimitKey, l journal.LimitKey) []journal.LimitKey {
	i := slices.IndexFunc(to, func(k journal.LimitKey) bool { return k.Key == l.Key })
	if i < 0 {
		return append(to, l)
	}
	k := &to[i]
	k.Max = min(k.Max, l.Max)
	k.ReleaseWhileWaiting = k.ReleaseWhileWaiting && l.ReleaseWhileWaiting
	k.SkipWhenFull = k.SkipWhenFull || l.SkipWhenFull
	return to
}

// keyOf runs the author's key function, whose panic refuses the start.
func (l limit[In]) keyOf(in In) (k string, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = panicError("in a LimitBy key function", v)
		}
	}()
	return l.key(in), nil
}

// ScheduleDef is a schedule as data: nothing in it is a Go function, so its
// row holds all of it and any worker in any process fires it with the same
// input. Register it with a worker, or put it at run time through an engine.
type ScheduleDef struct {
	Flow   string    // the name of the flow it starts
	Name   string    // unique per flow
	Spec   cron.Spec // when it ticks, and in which time zone
	Input  []byte    // the canonical JSON of every tick's input
	Writer string    // the flow version and Go type that built Input

	Misfire       MisfirePolicy // what happens to the ticks nobody fired in time
	Window        time.Duration // how old a missed tick may be; 0: any age
	SkipIfRunning bool          // no run while that of an earlier tick goes on
	Jitter        time.Duration // a tick's run starts up to this much later
	Revision      int           // a worker writes the schedule only over a lower one

	bad error
}

// Err is the mistake Schedule found, or nil: a bad name or expression, or an
// input that does not encode. A host refuses the schedule.
func (d ScheduleDef) Err() error { return d.bad }

// TickKey is the run key of the tick at t, one form on every worker, so a tick
// fired twice starts one run.
func (d ScheduleDef) TickKey(t time.Time) string { return scheduleKey(d.Name, t) }

// Slot is the limit key that SkipIfRunning holds. It names the flow, since
// limit keys are shared by every flow.
func (d ScheduleDef) Slot() string { return scheduleSlot(d.Flow, d.Name) }

// ScheduleOption is an option of Schedule.
type ScheduleOption interface{ scheduleOpt(*ScheduleDef) }

type scheduleFunc func(*ScheduleDef)

func (f scheduleFunc) scheduleOpt(d *ScheduleDef) { f(d) }

// MisfirePolicy says what happens to ticks that nobody fired at their time, since
// no worker ran or all were late. A tick at most a minute late, or two polls of the
// engine when that is longer, is on time: Skip fires it too.
type MisfirePolicy int

const (
	// FireOnce makes one run for all ticks that wait, the one of the newest. It is
	// the default. A schedule that fires more often than the engine polls, every few
	// seconds, loses ticks with it, those on time too: use FireAll there.
	FireOnce MisfirePolicy = iota
	Skip                   // no run for a tick that was missed
	// FireAll makes one run for each tick. The runs of several missed ticks are all
	// due now and go on beside each other, in no order: a body must not count on
	// the run of an older tick having ended. For one piece of work for each missed time, in
	// order, use FireOnce and let its one run go over all that is due by its Tick and not
	// done yet. After a long gap that is a long history, in which each call is slower than
	// the one before: go on with ContinueAsNew after each hundred, which keeps the Tick, or,
	// when the order does not matter, Spawn a child for each, with its time in the input.
	// The run of the next tick would do again what this one has not done yet: give the flow
	// a LimitBy of one, so that it waits. With SkipIfRunning it is refused: of several missed
	// ticks one would run, and the others be skipped for good.
	FireAll
)

// Misfire sets what happens to ticks missed within the last window; 0 is no
// bound, and below 0 is refused with ErrMisuse.
//
// A tick is missed when it is fired more than a minute late, or two polls of the
// engine if that is longer. One fired sooner is on time and starts its run under
// every policy, Skip included.
func Misfire(p MisfirePolicy, window time.Duration) ScheduleOption {
	return scheduleFunc(func(d *ScheduleDef) { d.Misfire, d.Window = p, window })
}

// SkipIfRunning skips a tick while the run of an earlier one is queued, works or waits, also
// between two tries: a Retry of weeks skips the ticks of weeks. A run that failed or stopped
// as changed does not count, and neither does one whose tick came before the schedule had this
// option: after the release that adds it, one tick may still start beside such a run.
// FireAll, which makes a run for each tick, is refused beside it.
func SkipIfRunning() ScheduleOption {
	return scheduleFunc(func(d *ScheduleDef) { d.SkipIfRunning = true })
}

// Jitter starts each tick's run up to j later, so many schedules on the same
// minute do not all start at once. The tick itself, and its key, do not move. 0 is
// no delay, and below 0 is refused with ErrMisuse.
func Jitter(j time.Duration) ScheduleOption {
	return scheduleFunc(func(d *ScheduleDef) { d.Jitter = j })
}

// Revision orders what code writes for one schedule: a worker writes the row
// only when its revision is higher. Raise it with every change to a schedule
// declared in code, so an old worker that restarts never brings an old one
// back. A new Version of the flow, or a new name of the input's Go type, is no
// change to the schedule.
func Revision(n int) ScheduleOption {
	return scheduleFunc(func(d *ScheduleDef) { d.Revision = n })
}

// Schedule starts a run of fl at every tick of spec, with one input. The body
// reads the tick's planned time from Info(ctx).Tick, never from the clock. It is
// in UTC: for the day in the schedule's zone, use Tick.In(zone). [RunInfo] says what
// it is for a run that an operator triggered.
//
// Load the zone of spec with cron.LoadZone. ErrMisuse is for one that not every
// worker would read alike: time.Local, and a zone without a name. So it is for an
// expression that never fires, such as "0 0 30 2 *", the 30th of February.
func Schedule[In, Out any](fl Flow[In, Out], name string, spec cron.Spec, in In, opts ...ScheduleOption) ScheduleDef {
	d := ScheduleDef{Flow: fl.Name(), Name: name, Spec: spec, Writer: writerOf[In](fl.Name(), fl.Version())}
	for o := range given(opts) {
		o.scheduleOpt(&d)
	}
	d.bad = fl.Err()
	if d.bad == nil {
		d.bad = validID("schedule name", name)
	}
	if d.bad == nil {
		s, err := cron.Parse(spec.Expr)
		if err != nil {
			d.bad = fmt.Errorf("%w: schedule %s: %w", ErrMisuse, name, err)
		} else if s.Next(time.Unix(0, 0), nil).IsZero() { // the same from any day on and in any zone
			d.bad = fmt.Errorf("%w: schedule %s: %q never fires: no month of it has such a day", ErrMisuse, name, spec.Expr)
		}
	}
	if d.bad == nil {
		d.bad = cmp.Or(checkFiring(d), checkZone(name, spec.Loc))
	}
	if d.bad == nil {
		d.Input, d.bad = canonical(in)
	}
	return d
}

// checkFiring refuses the options that say when a run starts and cannot be meant.
func checkFiring(d ScheduleDef) error {
	switch {
	case d.Misfire < FireOnce || d.Misfire > FireAll:
		return fmt.Errorf("%w: schedule %s: there is no misfire policy %d", ErrMisuse, d.Name, d.Misfire)
	case d.Window < 0:
		return fmt.Errorf("%w: schedule %s: Misfire within %v: the window is 0, for no bound, or more", ErrMisuse, d.Name, d.Window)
	case d.Misfire == FireAll && d.SkipIfRunning:
		return fmt.Errorf("%w: schedule %s: FireAll with SkipIfRunning: of several missed ticks one would run, and the others be skipped for good; to run each, one after another, give the flow a LimitBy of one, and for the newest alone take FireOnce", ErrMisuse, d.Name)
	case d.Jitter < 0:
		return fmt.Errorf("%w: schedule %s: Jitter(%v): it is 0, for no delay, or more", ErrMisuse, d.Name, d.Jitter)
	}
	return nil
}

// checkZone refuses a zone that would mean other hours on another machine, or
// could not be saved: the machine's own, one without a name, and one that changes
// its offset and is not in the zone database.
func checkZone(schedule string, loc *time.Location) error {
	if loc == nil || loc == time.UTC {
		return nil
	}
	at := time.Unix(0, 0).In(loc)
	start, end := at.ZoneBounds()
	_, offset := at.Zone()
	fixed := start.IsZero() && end.IsZero()
	var why error
	switch name := loc.String(); {
	case loc == time.Local || name == "Local":
		why = errors.New("time.Local is another zone on another machine: load one by name with cron.LoadZone")
	case fixed && name == "" && offset != 0:
		why = errors.New("its time zone has no name: load one with cron.LoadZone, or give it one with time.FixedZone")
	case !fixed:
		_, why = cron.LoadZone(name)
	}
	if why == nil {
		return nil
	}
	return fmt.Errorf("%w: schedule %s: %w", ErrMisuse, schedule, why)
}
