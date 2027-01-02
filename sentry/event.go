package sentry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
)

// DefaultFingerprint groups events by what failed, the flow, a try's kind
// and action, a run error's kind (TypeCall or TypeError, so a flow's own
// ErrTimeout and a call's timeout are two issues), and the error code, so a
// failure that keeps coming back is one issue whatever the run. A failure
// with no code is grouped by a short hash of the error text the event sends,
// if any: a try of a Run, which has no action, by its saved message; a run's
// error, whose text is sent only with WithErrorText, by its whole message
// then, wrapping included, as the journal saves it. Call keys ("pay#2:
// charge#0: "), wherever they stand, are taken out first, and only a
// message's first line counts, with pointers taken out, so one panic is one
// issue. The call's key is left out, here and in the hash: its id can be
// built from data ("fetch-"+orderID), which would split one failure into an
// issue per order, and its position ("#2") says only in what order the
// calls ran, which must not split an issue either; a fingerprint that wants
// the id reads Failure.Call. By default every run error with no code in a
// flow is one issue per kind; register codes in the host's table to split
// them. Only the hash goes into the fingerprint, which the app's scrubbing
// does not reach.
func DefaultFingerprint(f Failure) []string {
	last := f.Code
	if f.Code == "" && (f.What == WhatRun || f.Action == "") {
		last = errorKey("", textOf(f.Err))
	}
	return []string{"ubgo-workflow", string(f.What), f.Flow, f.Kind, f.Type, f.Action, last}
}

// textOf is the message an error is grouped by, without its call keys: a
// saved one, none for a withheld one, and the whole text of an error sent as
// the host hands it over, which is what the journal saved of it. Only text
// that is sent is hashed, so a fingerprint never carries a hash of a withheld
// card number.
func textOf(err error) string {
	switch e := err.(type) {
	case *savedError:
		return withoutKeys(e.msg)
	case *withheld:
		return ""
	}
	return withoutKeys(err.Error())
}

// withoutKeys is msg with every call key taken out, and the ": " after one.
// Two keys in a row share the character between them, so it repeats until
// none is left; each pass makes msg shorter, so it ends.
func withoutKeys(msg string) string {
	for {
		out := callKeys.ReplaceAllString(msg, "$1")
		if out == msg {
			return out
		}
		msg = out
	}
}

// callKeys are the call keys in a message wherever they stand: one per call
// an error passed through ("ctx: pay#2: charge#0: declined"), and the ones
// the core's texts name ("the last one that failed, step#3;", "at charge#1
// (do)", "saved call pay#0 was not reached"). A key is an id of the core's
// characters, at most 128 of them, "#" and the position, with no id
// character before it.
var callKeys = regexp.MustCompile(`(^|[^a-zA-Z0-9._\-:@+=])[a-zA-Z0-9._\-:@+=]{1,128}#[0-9]+(: )?`)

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
			r.cfg.log(ctx, slog.LevelError, "sentry: sending a failure panicked", "run", f.Run, "panic", p)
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
	for i := range ev.Exception {
		ev.Exception[i].Stacktrace = nil // the sender's own stack, with its source lines: it says nothing of the failure
	}
	if n := len(ev.Exception); n > 0 {
		switch {
		case f.What == WhatTry:
			ev.Exception[n-1].Type = f.Kind // "do" or "run": the journal keeps no Go type
		case f.Type != "":
			ev.Exception[n-1].Type = f.Type // the run error's kind, in both forms, the text sent or not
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
	for k, v := range t {
		t[k] = clip(v)
	}
	return t
}

// maxTagValue is the longest tag value Sentry keeps: it drops a longer one
// without notice.
const maxTagValue = 200

// clip turns control characters (a newline, a tab) into spaces, since
// Sentry drops a tag value that holds one, and cuts v to maxTagValue bytes,
// at the start of a UTF-8 character.
func clip(v string) string {
	v = strings.Map(func(c rune) rune {
		if unicode.IsControl(c) {
			return ' '
		}
		return c
	}, v)
	if len(v) <= maxTagValue {
		return v
	}
	n := maxTagValue
	for n > 0 && !utf8.RuneStart(v[n]) {
		n--
	}
	return v[:n]
}

// log writes one line. A log handler that panics loses that line alone: the failure is still
// sent, and the process goes on.
func (c config) log(ctx context.Context, level slog.Level, msg string, args ...any) {
	defer func() { _ = recover() }()
	c.logger.Log(ctx, level, msg, args...)
}

// labels are the run's labels the options let through, read from the
// LabelSource; none when no option asked for them or the read failed. Each
// read runs in its send's goroutine, bounded by WithLabelTimeout; sends left
// running past a ctx may overlap, so a stuck source can hold several reads at
// once while Start goes on.
func (r *Reporter) labels(ctx context.Context, f Failure) map[string]string {
	c := r.cfg
	if c.labels == nil || !c.allLabels && len(c.keys) == 0 {
		return nil
	}
	info, err := c.readLabels(ctx, f)
	if err != nil {
		c.log(ctx, slog.LevelWarn, "sentry: reading the run's labels failed; sent without them", "run", f.Run, "err", err)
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
	if f.Generation > 0 {
		c["generation"] = f.Generation
	}
	if f.Attempt > 0 {
		c["attempt"] = f.Attempt
	}
	if f.Try > 0 {
		c["try"] = f.Try
	}
	return c
}

// readLabels reads f's run under the label timeout, in a goroutine of its
// own, so a source that ignores its ctx holds the sender up for the timeout
// only: the event then goes out without labels, and that goroutine is left
// until the source returns. A panic in the source is an error too.
func (c config) readLabels(ctx context.Context, f Failure) (workflow.RunInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, c.lookup)
	defer cancel()
	type answer struct {
		info workflow.RunInfo
		err  error
	}
	done := make(chan answer, 1)
	go func() {
		a := answer{err: errors.New("sentry: the label source did not return")} // a runtime.Goexit in the source
		defer func() {
			if p := recover(); p != nil {
				a = answer{err: fmt.Errorf("sentry: the label source panicked: %v", p)}
			}
			done <- a
		}()
		info, err := c.labels.Info(ctx, workflow.RunRef{Flow: f.Flow, ID: f.Run})
		a = answer{info: info, err: err}
	}()
	select {
	case a := <-done:
		return a.info, a.err
	case <-ctx.Done():
		return workflow.RunInfo{}, fmt.Errorf("sentry: the label source did not answer: %w", ctx.Err())
	}
}
