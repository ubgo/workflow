package sentry

import (
	"context"
	"errors"
	"reflect"
	"strconv"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
)

// DefaultFingerprint groups events by what failed, the flow, a try's kind
// and action, and the error code, so a failure that keeps coming back is one
// issue whatever the run or the error's text. A run's error with no code is
// grouped by its innermost Go type; a try's error comes from the journal as
// text only, so a try with no code is grouped by flow, kind and action alone. The call's id is left out, since an id built from data
// would split one failure into many issues; a fingerprint that wants it reads
// Failure.Call.
func DefaultFingerprint(f Failure) []string {
	kind := f.Code
	if kind == "" && f.What == WhatRun {
		kind = errorType(f.Err)
	}
	return []string{"ubgo-workflow", string(f.What), f.Flow, f.Kind, f.Action, kind}
}

// errorType is the Go type of the innermost error of err's chain.
func errorType(err error) string {
	if err == nil {
		return ""
	}
	for {
		next := errors.Unwrap(err)
		if next == nil {
			return reflect.TypeOf(err).String()
		}
		err = next
	}
}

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
	ctx, cancel := context.WithTimeout(ctx, c.lookup)
	defer cancel()
	info, err := c.labels.Info(ctx, workflow.RunRef{Flow: f.Flow, ID: f.Run})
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
