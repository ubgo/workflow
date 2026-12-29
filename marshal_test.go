package workflow

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const leakMark = "sk_live_MATRIX"

type mxTok string

func (mxTok) WorkflowSecret() {}

// Each holder writes "R" from its own method; whether json calls it depends on
// the receiver and on where json meets the value.
type (
	jsonValPub  struct{ Tok mxTok }
	jsonValPriv struct{ tok mxTok }
	jsonPtrPub  struct{ Tok mxTok }
	jsonPtrPriv struct{ tok mxTok }
	textValPub  struct{ Tok mxTok }
	textValPriv struct{ tok mxTok }
	textPtrPub  struct{ Tok mxTok }
	textPtrPriv struct{ tok mxTok }
)

func (jsonValPub) MarshalJSON() ([]byte, error)   { return []byte(`"R"`), nil }
func (jsonValPriv) MarshalJSON() ([]byte, error)  { return []byte(`"R"`), nil }
func (*jsonPtrPub) MarshalJSON() ([]byte, error)  { return []byte(`"R"`), nil }
func (*jsonPtrPriv) MarshalJSON() ([]byte, error) { return []byte(`"R"`), nil }
func (textValPub) MarshalText() ([]byte, error)   { return []byte("R"), nil }
func (textValPriv) MarshalText() ([]byte, error)  { return []byte("R"), nil }
func (*textPtrPub) MarshalText() ([]byte, error)  { return []byte("R"), nil }
func (*textPtrPriv) MarshalText() ([]byte, error) { return []byte("R"), nil }

// positions puts one holder where json meets it addressable or not.
func positions[T any](v T) map[string]any {
	return map[string]any{
		"top":     v,
		"pointer": &v,
		"field":   struct{ H T }{v},
		"slice":   []T{v},
		"map":     map[string]T{"k": v},
	}
}

// Whatever encoding/json really writes decides: a value is refused exactly
// when what json writes holds the secret, so a redacting marshaler json calls
// is accepted and one it does not call is no shield. One function,
// writesItself, follows json's rule (M1 blind review 12, B1).
func TestSecretFollowsWhatJSONWrites(t *testing.T) {
	cases := map[string]map[string]any{
		"json/value/exported":     positions(jsonValPub{Tok: leakMark}),
		"json/value/unexported":   positions(jsonValPriv{tok: leakMark}),
		"json/pointer/exported":   positions(jsonPtrPub{Tok: leakMark}),
		"json/pointer/unexported": positions(jsonPtrPriv{tok: leakMark}),
		"text/value/exported":     positions(textValPub{Tok: leakMark}),
		"text/value/unexported":   positions(textValPriv{tok: leakMark}),
		"text/pointer/exported":   positions(textPtrPub{Tok: leakMark}),
		"text/pointer/unexported": positions(textPtrPriv{tok: leakMark}),
	}
	leaks, kept := 0, 0
	for name, at := range cases {
		for pos, v := range at {
			b, err := json.Marshal(v)
			if err != nil {
				t.Fatalf("%s/%s: %v", name, pos, err)
			}
			leak := strings.Contains(string(b), leakMark)
			if leak {
				leaks++
			} else {
				kept++
			}
			_, cerr := canonical(v)
			_, rerr := encodeResult(v)
			for what, err := range map[string]error{"input": cerr, "result": rerr} {
				if refused := errors.Is(err, ErrSecret); refused != leak || !refused && err != nil {
					t.Errorf("%s/%s as %s: json writes %s, refused %v (%v)", name, pos, what, b, refused, err)
				}
			}
		}
	}
	if leaks == 0 || kept == 0 {
		t.Fatalf("the matrix proves nothing: %d leak, %d kept", leaks, kept)
	}
}
