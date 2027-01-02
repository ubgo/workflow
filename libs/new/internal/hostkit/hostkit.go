// Package hostkit is how the hosts of this module (the engine) reach the
// root package's own rules for codecs, fingerprints and saved errors without
// the root exporting a name for them: the root fills these in when it is
// loaded. Only packages of this module can import it.
package hostkit

import (
	"context"
	"time"

	"github.com/ubgo/workflow/journal"
)

var (
	// JSON is the codec every host has.
	JSON journal.Codec
	// KeyHashScheme is the scheme new runs of a host with codec c use.
	KeyHashScheme func(c journal.Codec) string
	// SchemeOf is the scheme a fingerprint was made under.
	SchemeOf func(fp string) string
	// Fingerprint is "<scheme>:<hex>" of a canonical input.
	Fingerprint func(ctx context.Context, c journal.Codec, scheme string, canon []byte) (string, error)
	// Seal passes plain JSON through a codec.
	Seal func(ctx context.Context, c journal.Codec, info journal.CodecInfo, plain []byte) ([]byte, error)
	// Open is the plain JSON of saved bytes, read by the codec named.
	Open func(ctx context.Context, host journal.Codec, name string, info journal.CodecInfo, b []byte) ([]byte, error)
	// Decode reads plain JSON that was saved into v, as the core does: one that lacks a
	// field tagged as required is an error, and not a zero.
	Decode func(b []byte, v any) error
	// HashInCall is the hex hash of b under the hash key of the run whose call, or plain
	// job, ctx is of: what is saved readable, as a delivery id, lets nobody test a guess of
	// an encrypted payload then. ctx has to be one that workflow.CallKey takes.
	HashInCall func(ctx context.Context, b []byte) (string, error)
	// HostCall refuses a call that changes something on a host, named what, when ctx is a
	// flow's own Ctx or comes from one: it is not a saved call, so every pass would make it
	// again. A plain job's body may make it, as it may start a run, and inside a dry run it
	// is workflow.ErrNoDryRun.
	HostCall func(ctx context.Context, what string) error
	// CheckFlowName refuses a name that workflow.Define refuses.
	CheckFlowName func(name string) error
	// CheckScheduleName refuses a name that workflow.Schedule refuses.
	CheckScheduleName func(name string) error
	// CheckRunKey refuses a run key that the option workflow.Key refuses.
	CheckRunKey func(key string) error
	// CheckSignalName refuses a name that a send by workflow.Signal refuses.
	CheckSignalName func(name string) error
	// CheckDeliveryID refuses a delivery id that the option workflow.DeliveryID refuses.
	CheckDeliveryID func(id string) error
	// WatchHooks wraps a host's hooks so that a hook's panic is recovered,
	// handed to report and changes nothing: the one wrapper RunInline uses.
	WatchHooks func(hooks []journal.Hooks, report func(what string, c journal.CallInfo, v any)) []journal.Hooks
	// GaveBack reports a codec error after which a run is given back.
	GaveBack func(err error) bool
	// Untold is an error that says nothing of what a run did, as the one who asked gets it: not
	// permanent, whoever marked it. A *workflow.RunError is returned as it is.
	Untold func(err error) error
	// Save is err as the journal keeps it, under a host's *workflow.ErrorCodes
	// (nil: the built-in codes). It leaves out a decoder's text, which may
	// quote the payload.
	Save func(codes journal.Codes, err error) *journal.SavedError
	// Shown is the only form of a run's error a host hands to an Observer or
	// a hook: the error rebuilt from what was saved, so a decoder's text that
	// the save left out under a sealing codec never reaches host code that
	// may send it on. nil when nothing was saved.
	Shown func(codes journal.Codes, status journal.RunStatus, s *journal.SavedError) error
	// Failure is the failed-call key and the codes of an error Shown made,
	// read from its fields, never from its text.
	Failure func(codes journal.Codes, err error) (call, code string)
	// Settings reads what Define was told that only a host needs.
	SettingsOf func(def any) Settings
	// RunTimeout ends a run whose whole-run Timeout passed.
	RunTimeout error
)

// Settings are the define options a host reads.
type Settings struct {
	Queue   string
	Timeout time.Duration
	Body    bool // false for a Ref: a worker refuses it
	// SkipWhenFull: a limit of the flow has it, so a start without the
	// body (a Ref) cannot be judged and is refused.
	SkipWhenFull bool
}
