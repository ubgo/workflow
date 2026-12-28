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
// well, through a short hash of what the event sends: a run's error by its
// type (a failed call's is "*workflow.CallError"), and with WithErrorText by
// its innermost message too; a try of a Run, which has no action, by its
// saved message. Call keys ("pay#2: charge#0: ") are taken out first, so the
// order a call ran in never splits an issue, and only a message's first line
// counts, with pointers taken out, so one panic is one issue. Only the hash
// goes into the fingerprint, which the app's scrubbing does not reach. A run
// error with no code merges with every other one of its type in the flow;
// register codes (WithErrors tells this package the table) to split them. The
// call's id is left out, since an id built from data would split one failure
// into many issues; a fingerprint that wants it reads Failure.Call.
func DefaultFingerprint(f Failure) []string {
	last := f.Code
	if f.Code == "" && (f.What == WhatRun || f.Action == "") {
		last = errorKey(f.Type, textOf(f.Err))
	}
	return []string{"ubgo-workflow", string(f.What), f.Flow, f.Kind, f.Action, last}
}

// textOf is the message an error is grouped by, without its call keys: a
// saved one, none for a withheld one, and the innermost error's for an error
// sent as it is. Only text that is sent is hashed, so a fingerprint never
// carries a hash of a withheld card number.
func textOf(err error) string {
	switch e := err.(type) {
	case *savedError:
		return callKeys.ReplaceAllString(e.msg, "")
	case *withheld:
		return ""
	}
	_, msg := innermost(err)
	return callKeys.ReplaceAllString(msg, "")
}

// callKeys are the call keys in front of a saved message, one per call it
// passed through: "pay#2: charge#0: declined".
var callKeys = regexp.MustCompile(`^(\S+#[0-9]+: )+`)

// standIn reports whether err is this package's stand-in for an error.
func standIn(err error) bool {
	switch err.(type) {
	case *savedError, *withheld:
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
	if n := len(ev.Exception); n > 0 && standIn(f.Err) {
		switch {
		case f.What == WhatTry:
			ev.Exception[n-1].Type = f.Kind // "do" or "run": the journal keeps no Go type
		case f.Type != "":
			ev.Exception[n-1].Type = f.Type // the type the run's error had, not the stand-in's
		default:
			ev.Exception[n-1].Type = "error"
		}
	}
	tagged, untagged := splitLabels(r.labels(ctx, f))
	ev.Tags = tags(f, tagged)
	rc := runContext(f)
	if len(untagged) > 0 {
		rc["labels"] = untagged
	}
	ev.Contexts = map[string]sentrygo.Context{ContextName: rc}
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

// splitLabels parts labels into those whose key can be a Sentry tag key and
// the rest, which only WithAllLabels lets through.
func splitLabels(labels map[string]string) (tagged, untagged map[string]string) {
	for k, v := range labels {
		m := &tagged
		if !tagKey(k) {
			m = &untagged
		}
		if *m == nil {
			*m = map[string]string{}
		}
		(*m)[k] = v
	}
	return tagged, untagged
}

// tags are the fixed tags and the labels that can be tags.
func tags(f Failure, labels map[string]string) map[string]string {
	t := map[string]string{TagFlow: f.Flow, TagVersion: strconv.Itoa(f.Version), TagWhat: string(f.What), TagStatus: f.Status}
	for k, v := range map[string]string{TagCall: f.Call, TagKind: f.Kind, TagAction: f.Action, TagCode: f.Code} {
		if v != "" {
			t[k] = v
		}
	}
	for k, v := range labels {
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
