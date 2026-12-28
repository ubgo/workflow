package workflow

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"time"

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
	Name string
	Type reflect.Type
}

// DefineOption is an option of Define and Ref.
type DefineOption interface{ defineOpt(*flowSettings) }

type defineFunc func(*flowSettings)

func (f defineFunc) defineOpt(s *flowSettings) { f(s) }

// Version is the body's version, 1 when not given. A run is pinned to the
// version that started it: raise it for any change to the calls a flow makes,
// and keep the old body registered until its runs are gone.
func Version(n int) DefineOption {
	return defineFunc(func(s *flowSettings) { s.version, s.versionSet = n, true })
}

// UpgradeFrom lets this body also run the runs pinned to versions n and up,
// below its own, that have no body of their own. It keeps their old path with
// a branch on Info(ctx).Version. The pin does not move, so a rollback serves
// them again.
func UpgradeFrom(n int) DefineOption {
	return defineFunc(func(s *flowSettings) { s.upgrade = n })
}

// ContinueFrom lets the next ContinueAsNew generation of a run pinned to
// version n or later, below this body's, start on this body. Without it a
// generation keeps its run's pin. The body converts older state with a branch
// on Info(ctx).PrevPin.
func ContinueFrom(n int) DefineOption {
	return defineFunc(func(s *flowSettings) { s.carry = n })
}

// Named is a Signal of any payload type. It is sealed, so Accepts of anything
// else with a name does not compile.
type Named interface {
	Name() string
	payloadType() reflect.Type
}

// Accepts lists the signals the flow waits for, and binds the payload type of
// each: a Send of another one is refused, and so is a Wait that reads one as
// another type.
func Accepts(signals ...Named) DefineOption {
	return defineFunc(func(s *flowSettings) {
		for _, sig := range signals {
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
func Ref[In, Out any](name string, opts ...DefineOption) Flow[In, Out] {
	d := &definition[In, Out]{flowSettings: flowSettings{name: name}}
	for _, o := range opts {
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
	for what, n := range map[string]int{"UpgradeFrom": s.upgrade, "ContinueFrom": s.carry} {
		if n != 0 && (n < 1 || n >= max(s.version, 1)) {
			s.refuse(fmt.Errorf("%w: flow %s: %s(%d) on version %d: it must be 1 or more and below the version", ErrMisuse, s.name, what, n, max(s.version, 1)))
		}
	}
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
	Name() string
	Err() error
	Version() int
	UpgradeFrom() int
	ContinueFrom() int
	RetryPolicy() RetryPolicy
	JobRetry() RetryPolicy
	Accepts() []SignalInfo
	// LimitKeys are the limits a run of this input holds, in the order they
	// were chained. The input is a run's plain canonical input.
	LimitKeys(input []byte) ([]journal.LimitKey, error)
	// CheckInput reports an input this body could not read, and CheckSignal a
	// signal the flow does not accept or a payload its type could not read.
	// Both take plain JSON. A host asks before it keeps a payload.
	CheckInput(input []byte) error
	CheckSignal(name string, payload []byte) error
	// Pass runs one pass over the journal.
	Pass(ctx context.Context, p journal.PassRequest) journal.PassResult
}

// CheckInput implements Definition.
func (fl Flow[In, Out]) CheckInput(input []byte) error {
	var in In
	if err := decodeSaved(input, &in); err != nil {
		return decodeError("the run's input", "", writerOf[In](fl.Name(), fl.Version()), err)
	}
	return nil
}

// CheckSignal implements Definition.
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

// ContinueOption is an option of ContinueAsNew. It has no member yet.
type ContinueOption interface{ continueOpt() }

// ContinueAsNew ends this generation of the run and starts the next one with
// this input: the same run, ref and key, an empty history, and every kept
// signal no wait took. It acts like a return: it never comes back to the body,
// the pass waits for its branches, and a body that calls it before every saved
// call was reached stops as changed. fl must be a definition of the running
// flow; its version chooses nothing, since the next generation keeps the
// run's pin unless a newer body opts in with ContinueFrom.
//
// It returns an error only for misuse: a call in a Go branch, another flow, an
// input that does not encode.
func (fl Flow[In, Out]) ContinueAsNew(ctx Ctx, in In, opts ...ContinueOption) error {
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
	h, err := hashUnder(p.store, p.codec, p.run.KeyHash, canon)
	if err != nil {
		return p.halt(p.stopOr(err))
	}
	saved, err := p.seal("", journal.PayloadInput, canon, 0)
	if err != nil {
		return p.halt(p.stopOr(err))
	}
	p.mu.Lock()
	sc.down = true
	p.next = &journal.Continue{Input: saved, Codec: p.codec.Name(), Writer: writerOf[In](fl.Name(), fl.Version()), Instance: generationInstance(p.run.FirstInstance, p.run.Generation+1, h)}
	p.mu.Unlock()
	return p.halt(nil)
}

// Pass runs one pass of the flow over the journal.
func (fl Flow[In, Out]) Pass(ctx context.Context, req journal.PassRequest) journal.PassResult {
	s := fl.settings()
	p := newPass(ctx, req, s)
	p.writer = writerOf[Out](s.name, s.version)
	switch {
	case s.bad != nil:
		return p.refused(s.bad)
	case fl.d.fn == nil:
		return p.refused(fmt.Errorf("%w: %s is a Ref to a flow another program defines", ErrMisuse, s.name))
	case req.DryRun != req.Begun.Dry:
		return p.refused(fmt.Errorf("%w: run %s and a pass with DryRun %v: a rehearsal is a run of its own", ErrMisuse, req.Run, req.DryRun))
	}
	var in In
	if err := p.open(req.Begun.Codec, "", journal.PayloadInput, req.Begun.Input, &in); err != nil {
		return p.refused(p.unreadable(err, decodeError("the run's input", req.Begun.Writer, writerOf[In](s.name, s.version), err)))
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
