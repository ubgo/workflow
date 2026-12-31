package recorder

import (
	"errors"
	"log/slog"

	"github.com/ubgo/workflow/clock"
)

// Defaults of a Recorder.
const (
	DefaultBuffer = 1024 // notices waiting for the writer
	DefaultEvents = 0    // bytes of an event line: none unless asked
)

// Option sets up a Recorder.
type Option func(*options)

type options struct {
	clock   clock.Clock
	buffer  int
	outputs int // max bytes of an output kept; 0: none
	inputs  int // max bytes of an input kept; 0: none
	events  int
	redact  Redactor
	onError func(op WriteOp, err error)
}

// WithClock sets the clock that stamps what the recorder sees; the default is
// the wall clock.
func WithClock(c clock.Clock) Option { return func(o *options) { o.clock = c } }

// WithBuffer is how many notices may wait for the writer; a notice that finds it
// full is dropped and the Reconciler fills the gap. 0 or less: DefaultBuffer.
func WithBuffer(n int) Option { return func(o *options) { o.buffer = n } }

// WithOutputs keeps run results, call results and signals sent to the run up to
// max bytes each, after redaction. By default none is kept: only its size.
// The end of a child or a group is never kept (Redactor).
func WithOutputs(max int) Option { return func(o *options) { o.outputs = max } }

// WithInputs keeps each run's start input up to max bytes, after redaction. By
// default none is kept. Only the Reconciler reads inputs (from the engine's
// view of the run); an Observer never sees one.
func WithInputs(max int) Option { return func(o *options) { o.inputs = max } }

// WithEvents keeps event lines up to max bytes each, after redaction; 0 keeps
// none. The default is DefaultEvents: none, since an event's attributes are
// the app's data and the history is closed by default.
func WithEvents(max int) Option { return func(o *options) { o.events = max } }

// WithRedactor sets the Redactor every kept body and error message passes first.
func WithRedactor(r Redactor) Option { return func(o *options) { o.redact = r } }

// WithOnError is told of every write that failed and of notices dropped (as one
// call per burst, with how many). A failed write never fails a run. It runs
// on Recorder.Run's or Reconciler.Run's goroutine, never on the engine's, and
// holds up that writer while it runs, so it should return soon. Without it they
// are warnings in slog.Default; nil ignores them. Recorder.Stats counts them either way.
func WithOnError(f func(op WriteOp, err error)) Option { return func(o *options) { o.onError = f } }

// WriteOp is what failed.
type WriteOp string

// The writes a recorder makes.
const (
	OpRun       WriteOp = "run"       // a run write from a notice
	OpCalls     WriteOp = "calls"     // a call write from a notice
	OpDrop      WriteOp = "drop"      // a notice found the buffer full, or was left at shutdown
	OpReconcile WriteOp = "reconcile" // a reconcile pass
	OpPrune     WriteOp = "prune"     // a retention pass
)

// ErrDropped is the error WithOnError gets with OpDrop.
var ErrDropped = errors.New("recorder: the buffer was full or the shutdown ran out of time; notices were dropped")

func newOptions(opts []Option) options {
	o := options{clock: clock.Real{}, buffer: DefaultBuffer, events: DefaultEvents, onError: logFailure}
	for _, f := range opts {
		if f != nil {
			f(&o)
		}
	}
	if o.buffer <= 0 {
		o.buffer = DefaultBuffer
	}
	if o.clock == nil {
		o.clock = clock.Real{}
	}
	return o
}

// logFailure is WithOnError when it is not given.
func logFailure(op WriteOp, err error) {
	slog.Warn("recorder: the copy of the runs is behind", "op", string(op), "error", err)
}

func (o *options) fail(op WriteOp, err error) {
	if o.onError != nil {
		o.onError(op, err)
	}
}
