package recorder

import (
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
	PayloadCall   PayloadKind = "call"   // a call's result, or a kept signal
	PayloadEvent  PayloadKind = "event"  // an Event's line: {"msg":..., "attrs":{...}}
	PayloadError  PayloadKind = "error"  // an error message, as text
)

// PayloadInfo says what is about to be kept, so one Redactor can treat
// flows, calls and kinds apart.
type PayloadInfo struct {
	Kind  PayloadKind
	Flow  string
	Call  string // the call's id; "" for the run's own bodies
	Codec string // the codec that wrote the body; "" for an error
}

// Redactor scrubs a body before it is kept. It runs on the recorder's writer
// and the reconciler, never on a pass; it must be safe for concurrent use
// and must not change its input (return a new slice).
type Redactor interface {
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
// nothing to redact is kept byte for byte.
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
	if err := json.Unmarshal(body, &v); err != nil {
		return body
	}
	changed := false
	for _, p := range jp {
		var c bool
		v, c = redactAt(v, p)
		changed = changed || c
	}
	if !changed {
		return body
	}
	out, err := json.Marshal(v)
	if err != nil {
		return nil // never keep a body that was to be redacted and could not be
	}
	return out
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

// body is a body as it is kept: redacted, then dropped when over max. size
// is the size before either.
func (o *options) body(info PayloadInfo, b []byte, max int) (kept []byte, size int) {
	size = len(b)
	if size == 0 || max <= 0 {
		return nil, size
	}
	if o.redact != nil {
		b = o.redact.Redact(info, b)
	}
	if len(b) > max {
		return nil, size
	}
	return append([]byte(nil), b...), size
}

// errText is an error as it is kept: redacted when a Redactor is set.
func (o *options) errText(flow, call, msg, code string) *Error {
	if o.redact != nil {
		msg = string(o.redact.Redact(PayloadInfo{Kind: PayloadError, Flow: flow, Call: call}, []byte(msg)))
	}
	return &Error{Msg: msg, Code: code}
}
