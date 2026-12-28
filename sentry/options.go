package sentry

import (
	"context"
	"log/slog"
	"time"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
)

// LabelSource reads a run's labels when its event is sent. *engine.Engine is
// one.
type LabelSource interface {
	Info(ctx context.Context, ref workflow.RunRef) (workflow.RunInfo, error)
}

// Option configures a Reporter.
type Option func(*config)

type config struct {
	changed     bool
	tries       bool
	errorText   bool
	labels      LabelSource
	keys        map[string]bool
	allLabels   bool
	lookup      time.Duration
	runLevel    sentrygo.Level
	tryLevel    sentrygo.Level
	fingerprint func(Failure) []string
	event       func(*sentrygo.Event, Failure) *sentrygo.Event
	queue       int
	logger      *slog.Logger
}

func defaults() config {
	return config{lookup: 5 * time.Second, runLevel: sentrygo.LevelError, tryLevel: sentrygo.LevelWarning,
		fingerprint: DefaultFingerprint, queue: 256, logger: slog.New(slog.DiscardHandler)}
}

// WithChanged also reports a run that stops changed: its code no longer fits
// its history, and an operator must reset or resume it.
func WithChanged() Option { return func(c *config) { c.changed = true } }

// WithTries also reports every failed try of a Do or a Run: one that is
// retried and a call's last one. A busy flow with retries sends many events.
func WithTries() Option { return func(c *config) { c.tries = true } }

// WithErrorText sends the text of a run's error that the journal did not
// save: an error the flow returned itself, or a panic. Without it such an
// error is sent as its Go type only, since its text may quote the input or
// a payload, which a sealing codec hides only in the saved form. A failed
// call's error and a try's are always sent as the journal saved them.
func WithErrorText() Option { return func(c *config) { c.errorText = true } }

// WithLabels sends the run's labels with these keys as tags
// (workflow.label.<key>), read from src when the event is sent. Labels are
// not sent unless chosen, since they can hold tenant or user ids.
func WithLabels(src LabelSource, keys ...string) Option {
	return func(c *config) {
		c.labels = src
		if c.keys == nil {
			c.keys = map[string]bool{}
		}
		for _, k := range keys {
			c.keys[k] = true
		}
	}
}

// WithAllLabels sends every label of the run, read from src. Prefer
// WithLabels: a label added later is then sent without anyone deciding it.
func WithAllLabels(src LabelSource) Option {
	return func(c *config) { c.labels, c.allLabels = src, true }
}

// WithLabelTimeout bounds one label read, 5 seconds by default; a d of zero
// or less keeps the default. A read that fails or times out sends the event
// without labels. Reads run one event at a
// time, so while the source hangs the sender handles one event per timeout.
func WithLabelTimeout(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.lookup = d
		}
	}
}

// WithLevels sets the level of a run's event and of a try's (LevelError and
// LevelWarning by default).
func WithLevels(run, try sentrygo.Level) Option {
	return func(c *config) { c.runLevel, c.tryLevel = run, try }
}

// WithFingerprint replaces how events are grouped into Sentry issues;
// DefaultFingerprint by default.
func WithFingerprint(fn func(Failure) []string) Option {
	return func(c *config) {
		if fn != nil {
			c.fingerprint = fn
		}
	}
}

// WithEvent runs fn on each event just before it is sent; fn returns the
// event to send, or nil to drop it. It runs on the goroutine that sends:
// Start's, or a Flush's that sends what no Start is there to send, so two
// calls of fn can run at once and fn must be safe for that. It never runs in
// the observer.
func WithEvent(fn func(*sentrygo.Event, Failure) *sentrygo.Event) Option {
	return func(c *config) { c.event = fn }
}

// WithQueue sets how many failures wait for Start's goroutine (256 by
// default); one more is dropped and counted by Dropped.
func WithQueue(n int) Option { return func(c *config) { c.queue = max(n, 1) } }

// WithLogger gets what goes wrong while sending: a label read that failed, a
// panic in WithEvent. Nil discards, the default.
func WithLogger(l *slog.Logger) Option {
	return func(c *config) {
		if l != nil {
			c.logger = l
		}
	}
}
