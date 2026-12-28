package sentry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
)

// DefaultFingerprint groups events by what failed, the flow, a try's kind
// and action, and the error code, so a failure that keeps coming back is one
// issue whatever the run. A failure with no code is grouped by its error as
// well, through a short hash: a failed call's by its saved message, with the
// leading call keys ("build#0: ") taken out, so the order a call ran in
// never splits an issue; a run's other errors by their Go type alone, or, with
// WithErrorText, by the type and the innermost error's message. Only the first
// line of a message counts, with pointers taken out, so one panic is one
// issue. Only the hash goes into the fingerprint, which the app's scrubbing
// does not reach. A run error known only by its type merges every failure of
// that type in a flow; a message that holds ids splits its issue; a code
// avoids both. A Do's try with no code is grouped by flow, kind and action;
// a Run's try, which has no action, by its saved message too. The call's id is
// left out, since an id built from data would split one failure into many
// issues; a fingerprint that wants it reads Failure.Call.
func DefaultFingerprint(f Failure) []string {
	last := f.Code
	if f.Code == "" && (f.What == WhatRun || f.Action == "") {
		last = errorKey(f.Type, textOf(f.Err))
	}
	return []string{"ubgo-workflow", string(f.What), f.Flow, f.Kind, f.Action, last}
}

// textOf is the message an error is grouped by: a saved one without its call
// keys, none for a type-only one, and the innermost error's for an error sent
// as it is.
func textOf(err error) string {
	switch e := err.(type) {
	case *savedError:
		return callKeys.ReplaceAllString(e.msg, "")
	case *typeOnly:
		return ""
	}
	_, msg := innermost(err)
	return msg
}

// callKeys are the call keys in front of a saved message, one per call it
// passed through: "pay#2: charge#0: declined".
var callKeys = regexp.MustCompile(`^(\S+#[0-9]+: )+`)

// standIn reports whether err is this package's stand-in for an error.
func standIn(err error) bool {
	switch err.(type) {
	case *savedError, *typeOnly:
		return true
	}
	return false
}

// typeName is err's Go type.
func typeName(err error) string { return reflect.TypeOf(err).String() }

// innermost is the Go type and message of the innermost error of err's
// chain. A join is followed through its first error.
func innermost(err error) (typ, msg string) {
	if err == nil {
		return "", ""
	}
	for {
		var next error
		switch u := err.(type) {
		case interface{ Unwrap() error }:
			next = u.Unwrap()
		case interface{ Unwrap() []error }:
			if errs := u.Unwrap(); len(errs) > 0 {
				next = errs[0]
			}
		}
		if next == nil {
			break
		}
		err = next
	}
	if ce, ok := err.(*workflow.CallError); ok {
		return typeName(err), ce.Message
	}
	return typeName(err), err.Error()
}

// errorKey is a short hash of an error's type and the normalised first line
// of its message.
func errorKey(typ, msg string) string {
	line, _, _ := strings.Cut(msg, "\n")
	line = pointers.ReplaceAllString(strings.TrimSpace(line), "0x")
	sum := sha256.Sum256([]byte(typ + "\x00" + line))
	return hex.EncodeToString(sum[:8])
}

// pointers are what differs between two runs of one first line: a panic's
// stack, with its goroutine numbers, is cut off before.
var pointers = regexp.MustCompile(`0x[0-9a-fA-F]+`)

// send builds f's event and hands it to sentry-go. A panic in WithEvent or in
// sentry-go is logged and the failure dropped, so one bad event never stops
// the sending.
func (r *Reporter) send(ctx context.Context, f Failure) {
	defer func() {
		if p := recover(); p != nil {
			r.cfg.logger.Error("sentry: sending a failure panicked", "run", f.Run, "panic", p)
		}
	}()
	client := r.hub.Client()
	if client == nil {
		r.dropped.Add(1)
		return
	}
	level := r.cfg.runLevel
	if f.What == WhatTry {
		level = r.cfg.tryLevel
	}
	ev := client.EventFromException(f.Err, level)
	if n := len(ev.Exception); n > 0 && f.Type != "" && standIn(f.Err) {
		ev.Exception[n-1].Type = f.Type // the type the run's error had, not the stand-in's
	}
	ev.Tags = r.tags(ctx, f)
	ev.Contexts = map[string]sentrygo.Context{ContextName: runContext(f)}
	ev.Fingerprint = r.cfg.fingerprint(f)
	if !f.At.IsZero() {
		ev.Timestamp = f.At
	}
	if r.cfg.event != nil {
		if ev = r.cfg.event(ev, f); ev == nil {
			return
		}
	}
	r.hub.Clone().CaptureEvent(ev)
}

// tags are the fixed tags and the labels the options let through.
func (r *Reporter) tags(ctx context.Context, f Failure) map[string]string {
	t := map[string]string{TagFlow: f.Flow, TagVersion: strconv.Itoa(f.Version), TagWhat: string(f.What), TagStatus: f.Status}
	for k, v := range map[string]string{TagCall: f.Call, TagKind: f.Kind, TagAction: f.Action, TagCode: f.Code} {
		if v != "" {
			t[k] = v
		}
	}
	for k, v := range r.labels(ctx, f) {
		t[TagLabelPrefix+k] = v
	}
	return t
}

// labels are the run's labels the options let through, read from the
// LabelSource; none when no option asked for them or the read failed. The
// reads run one at a time on the sending goroutine, each bounded by
// WithLabelTimeout, so a stuck source slows sending to one event per timeout
// and the queue fills and drops; keep the timeout short when that matters.
func (r *Reporter) labels(ctx context.Context, f Failure) map[string]string {
	c := r.cfg
	if c.labels == nil || !c.allLabels && len(c.keys) == 0 {
		return nil
	}
	info, err := c.readLabels(ctx, f)
	if err != nil {
		c.logger.Warn("sentry: reading the run's labels failed; sent without them", "run", f.Run, "err", err)
		return nil
	}
	out := map[string]string{}
	for k, v := range info.Labels {
		if c.allLabels || c.keys[k] {
			out[k] = v
		}
	}
	return out
}

// runContext is the per-run detail, kept out of tags because run ids would
// make every tag value unique.
func runContext(f Failure) sentrygo.Context {
	c := sentrygo.Context{"run_id": string(f.Run)}
	if f.Instance != "" {
		c["instance"] = f.Instance
	}
	if f.Try > 0 {
		c["try"] = f.Try
	}
	return c
}

// readLabels reads f's run under the label timeout; a panic in the source is
// an error, so the event goes out without labels.
func (c config) readLabels(ctx context.Context, f Failure) (info workflow.RunInfo, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("sentry: the label source panicked: %v", p)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, c.lookup)
	defer cancel()
	return c.labels.Info(ctx, workflow.RunRef{Flow: f.Flow, ID: f.Run})
}
