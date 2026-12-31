package recorder

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
)

// Redacted is what JSONPaths writes in place of a value.
const Redacted = "[REDACTED]"

// PayloadKind is which body a Redactor is asked about.
type PayloadKind string

// The bodies the history keeps.
const (
	PayloadInput  PayloadKind = "input"  // the run's start input
	PayloadOutput PayloadKind = "output" // the run's result
	PayloadCall   PayloadKind = "call"   // a call's result, or a signal sent to the run, kept or as a wait took it
	PayloadEvent  PayloadKind = "event"  // an Event's line: {"msg":..., "attrs":{...}}
	PayloadError  PayloadKind = "error"  // an error message, as text; also the message of a line the library wrote on the run's page
)

// PayloadInfo says what is about to be kept, so one Redactor can treat
// flows, calls and kinds apart.
type PayloadInfo struct {
	Kind  PayloadKind // which body it is
	Flow  string      // the flow of the run it belongs to
	Call  string      // the call's id; "" for the run's own bodies
	Codec string      // the codec that wrote the body; "" for an error
}

// Redactor scrubs a body before it is kept. It runs on the recorder's writer
// and the reconciler, never on a pass; it must be safe for concurrent use,
// must not change its input (return a new slice), and must return the same
// bytes for the same body: the Reconciler tells a new error from the one it
// copied by its redacted text.
//
// Every input, output, call result, event line, signal and error message
// passes it, each under its own PayloadKind, whether a notice or a copy
// brings it. A signal the library sends itself (the end of a child or of a
// group) wraps other runs' outputs and errors where a Redactor would not
// find them, so its body is never handed over and never kept, only its size,
// both on the signal and on the wait or select that took it; the child's own
// output and error are on the child's run. An error message may quote
// another run's: a parent that failed for its child carries the child's
// message, and is asked about under the parent's flow.
//
// What names or finds a run is kept as it is and never passes a Redactor:
// its key, labels and source, a call's id, action and child key, error codes
// and codec names. Keep secrets out of them.
type Redactor interface {
	// Redact returns the body to keep. Nil keeps none, only its size.
	Redact(info PayloadInfo, body []byte) []byte
}

// RedactFunc is a function as a Redactor.
type RedactFunc func(info PayloadInfo, body []byte) []byte

// Redact implements Redactor.
func (f RedactFunc) Redact(info PayloadInfo, body []byte) []byte { return f(info, body) }

// JSONPaths returns a Redactor that writes Redacted in place of the values
// at the given dot paths of a JSON body. A segment "*" matches every key of
// an object or element of an array; a number matches that array index. An
// event's attributes are under "attrs" ("attrs.token"). A body that is not
// JSON (an encrypted codec's, an error message) is kept as it is; one with
// nothing to redact is kept byte for byte, unless an object names a key
// twice: it is written again with the last value of each, as Go reads it.
func JSONPaths(paths ...string) (Redactor, error) {
	var jp jsonPaths
	for _, p := range paths {
		segs := strings.Split(p, ".")
		for _, s := range segs {
			if s == "" {
				return nil, fmt.Errorf("%w: recorder: empty segment in path %q", workflow.ErrMisuse, p)
			}
		}
		jp = append(jp, segs)
	}
	return jp, nil
}

type jsonPaths [][]string

// Redact implements Redactor.
func (jp jsonPaths) Redact(_ PayloadInfo, body []byte) []byte {
	if len(jp) == 0 || !json.Valid(body) {
		return body
	}
	var v any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber() // a number keeps its digits: a float64 rounds one above 2^53
	if err := dec.Decode(&v); err != nil {
		return body
	}
	changed := false
	for _, p := range jp {
		var c bool
		v, c = redactAt(v, p)
		changed = changed || c
	}
	// of two equal keys v holds the last alone, so a value under the first
	// was never looked at: the body is written again without it
	again := json.NewDecoder(bytes.NewReader(body))
	again.UseNumber() // else a number no float64 holds is an error
	if !changed && !repeatsKey(again) {
		return body
	}
	out, err := json.Marshal(v)
	if err != nil {
		return nil // never keep a body that was to be redacted and could not be
	}
	return out
}

// repeatsKey reports whether an object of the next value names a key twice.
func repeatsKey(dec *json.Decoder) bool {
	tok, err := dec.Token()
	if err != nil {
		return true // never seen on a valid body: write it again
	}
	open, ok := tok.(json.Delim)
	if !ok {
		return false
	}
	keys := map[string]bool{}
	for dec.More() {
		if open == '{' {
			tok, err := dec.Token()
			k, ok := tok.(string)
			if err != nil || !ok || keys[k] {
				return true
			}
			keys[k] = true
		}
		if repeatsKey(dec) {
			return true
		}
	}
	_, err = dec.Token() // the closing one
	return err != nil
}

// redactAt replaces the values at path in v.
func redactAt(v any, path []string) (any, bool) {
	if len(path) == 0 {
		return Redacted, true
	}
	seg, rest := path[0], path[1:]
	changed := false
	switch t := v.(type) {
	case map[string]any:
		for k, child := range t {
			if seg == "*" || seg == k {
				var c bool
				t[k], c = redactAt(child, rest)
				changed = changed || c
			}
		}
	case []any:
		i, err := strconv.Atoi(seg)
		for j, child := range t {
			if seg == "*" || err == nil && i == j {
				var c bool
				t[j], c = redactAt(child, rest)
				changed = changed || c
			}
		}
	}
	return v, changed
}

// scrub is the one place the Redactor is called: body and errText are the
// only ways a payload or an error text reaches a write, and both go through
// it.
func (o *options) scrub(info PayloadInfo, b []byte) []byte {
	if o.redact == nil {
		return b
	}
	return o.redact.Redact(info, b)
}

// body is a body as it is kept: redacted, then dropped when over max. size
// is the size before either.
func (o *options) body(info PayloadInfo, b []byte, max int) (kept []byte, size int) {
	size = len(b)
	if size == 0 || max <= 0 {
		return nil, size
	}
	b = o.scrub(info, b)
	if len(b) > max {
		return nil, size
	}
	return append([]byte(nil), b...), size
}

// errText is an error as it is kept: redacted when a Redactor is set, and
// text every store can hold (invalid UTF-8 and NUL bytes become U+FFFD), so
// it reads back as it was written.
func (o *options) errText(flow, call, msg, code string) *Error {
	msg = string(o.scrub(PayloadInfo{Kind: PayloadError, Flow: flow, Call: call}, []byte(msg)))
	msg = strings.ReplaceAll(strings.ToValidUTF8(msg, "\uFFFD"), "\x00", "\uFFFD")
	return &Error{Msg: msg, Code: code}
}
