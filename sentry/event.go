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
// issue whatever the run. A run's error with no code is grouped by its
// innermost error: a hash of its Go type and the first line of its message,
// with pointers taken out (a sentinel's message names
// it; a failed call's is the call's own message, without its key; a panic's
// first line leaves its stack out), so two unrelated failures never merge and
// one panic is one issue. Only the hash goes into the fingerprint, which the
// app's scrubbing does not reach. A first line that holds ids splits its
// issue, which a code avoids. A try's error comes from the journal as text only, so
// a try with no code is grouped by flow, kind and action alone. The call's id
// is left out, since an id built from data would split one failure into many
// issues; a fingerprint that wants it reads Failure.Call.
func DefaultFingerprint(f Failure) []string {
	if f.Code == "" && f.What == WhatRun {
		typ, msg := innermost(f.Err)
		return []string{"ubgo-workflow", string(f.What), f.Flow, f.Kind, f.Action, errorKey(typ, msg)}
	}
	return []string{"ubgo-workflow", string(f.What), f.Flow, f.Kind, f.Action, f.Code}
}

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
		return reflect.TypeOf(err).String(), ce.Message
	}
	return reflect.TypeOf(err).String(), err.Error()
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
