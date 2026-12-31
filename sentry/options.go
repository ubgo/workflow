package sentry

import (
	"context"
	"errors"
	"log/slog"
	"regexp"
	"time"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
)

// LabelSource reads a run's labels when its event is sent. *engine.Engine is
// one.
type LabelSource interface {
	// Info returns the run ref names, with its labels. An error, or a ctx that
	// ends first, sends the event without labels.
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
	logger      *slog.Logger
}

func defaults() config {
	return config{lookup: 5 * time.Second, runLevel: sentrygo.LevelError, tryLevel: sentrygo.LevelWarning,
		fingerprint: DefaultFingerprint, logger: slog.Default()}
}

// WithChanged also reports a run that stops changed: its code no longer fits
// its history, and an operator must reset or resume it.
func WithChanged() Option { return func(c *config) { c.changed = true } }

// WithTries also reports every failed try of a Do or a Run: one that is
// retried and a call's last one. A busy flow with retries sends many events.
func WithTries() Option { return func(c *config) { c.tries = true } }

// WithErrorText sends the text of a run's error (the flow's own, a child
// flow's, an action's or a panic's, whichever the run ended with) and of a
// try's (the action's error as the journal saved it). Without it a run's
// event names only the failed call's key and the error's kind, and a try's
// only its call's id, since the text may quote the input or a payload, and a
// sealing codec takes only the library's decode text out of what is saved.
func WithErrorText() Option { return func(c *config) { c.errorText = true } }

// WithLabels sends the run's labels with these keys as tags
// (workflow.label.<key>), read from src when the event is sent. Labels are
// not sent unless chosen, since they can hold tenant or user ids. Sentry drops
// a tag whose key is longer than 32 characters or holds other than letters,
// digits, '_', '.', ':' and '-', without notice, so New refuses a key that
// would make such a tag (ErrLabelKey): at most 17 characters after the
// prefix. It also drops a tag value longer than 200 bytes, so a longer
// value, of a label or of any other tag, is cut to its first 200 bytes, at
// the start of a UTF-8 character.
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
// A label whose key cannot be a Sentry tag (see WithLabels) goes into the
// "workflow" context's "labels" instead, where Sentry shows it but cannot
// search it.
func WithAllLabels(src LabelSource) Option {
	return func(c *config) { c.labels, c.allLabels = src, true }
}

// WithLabelTimeout bounds one label read, 5 seconds by default; a d of zero
// or less keeps the default. A read that fails or times out sends the event
// without labels. Each read runs in its send's goroutine; a send left
// running past Start's or Flush's ctx keeps its read, so reads may overlap.
// A source that ignores its ctx leaves each such read's goroutine behind
// until it returns.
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

// ErrLabelKey is New's refusal of a WithLabels key that cannot be a Sentry
// tag key.
var ErrLabelKey = errors.New("sentry: a label key that cannot be a Sentry tag key")

// tagKey reports whether k, after TagLabelPrefix, is a tag key Sentry keeps.
func tagKey(k string) bool { return len(TagLabelPrefix)+len(k) <= 32 && tagChars.MatchString(k) }

var tagChars = regexp.MustCompile(`^[a-zA-Z0-9_.:-]+$`)

// WithEvent runs fn on each event just before it is sent; fn returns the
// event to send, or nil to drop it. Each send runs on a goroutine of its
// own, started by Start or Flush, and a send left running past their ctx may
// overlap the next, so calls of fn can run at once and fn must be safe for
// that. It never runs in the observer.
func WithEvent(fn func(*sentrygo.Event, Failure) *sentrygo.Event) Option {
	return func(c *config) { c.event = fn }
}

// WithLogger gets what goes wrong while sending: a label read that failed, a
// panic in WithEvent. Without it they go to slog.Default, as that is when New is called.
// nil discards them.
func WithLogger(l *slog.Logger) Option {
	return func(c *config) {
		if l == nil {
			l = slog.New(slog.DiscardHandler)
		}
		c.logger = l
	}
}
