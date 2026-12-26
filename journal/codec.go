package journal

import (
	"context"
	"errors"
)

// JSONCodec is the name of the codec every host has. A payload saved with no
// codec name is its.
const JSONCodec = "json"

// Payload is what a Codec is asked to encode or decode.
type Payload string

const (
	PayloadInput  Payload = "input"
	PayloadOutput Payload = "output"
	PayloadSignal Payload = "signal"
	PayloadError  Payload = "error"
)

// CodecInfo says which payload a Codec handles. It grows by fields. Run
// and RunKey are fixed for the run's whole life, so a codec may bind a
// ciphertext to one of them; Key is not, since a signal has none and a record
// may move.
type CodecInfo struct {
	Run     RunID
	RunKey  string // the key the run was created with; "" when it has none
	Flow    string
	Key     string // the record's key; "" for a signal, and for a run's own input or output
	Payload Payload
	Labels  map[string]string
}

// Codec turns values into saved bytes and back. JSON is the default; an
// encrypting codec wraps another. The ctx carries the call's deadline, so a
// codec that asks a key service is bounded.
type Codec interface {
	Name() string
	Marshal(ctx context.Context, info CodecInfo, v any) ([]byte, error)
	Unmarshal(ctx context.Context, info CodecInfo, b []byte, v any) error
}

// KeyHasher is an optional interface of a Codec that hashes. With it, every
// hash that could reveal an input (the input fingerprints and the hashes
// inside keys) is keyed, so a copy of the store cannot be used to test
// guesses.
type KeyHasher interface {
	// KeyHashID names the hash key new runs use.
	KeyHashID() string
	// KeyHash is HMAC-SHA-256 of b under the named key, a retired one
	// included.
	KeyHash(ctx context.Context, keyID string, b []byte) ([]byte, error)
}

// KeyHolder is an optional interface of a Codec whose payloads and hashes name
// the key they were made with. A host asks it which runs it can work on.
type KeyHolder interface {
	// Holds reports whether the codec has a key, in use or retired: need is
	// "seal:<key id>" or "hash:<key id>", as in a MissingKeyError.
	Holds(need string) bool
}

// MissingKeyError is what a host lacks to read or match a run: another host may
// have it, so the run is given back and not stopped. Need is "codec:<name>",
// "seal:<key id>" or "hash:<key id>".
type MissingKeyError struct{ Need string }

func (e *MissingKeyError) Error() string {
	return "workflow: this host does not hold " + e.Need
}

// Temporary reports whether a codec's failure may pass on its own: a deadline,
// or an error with a Temporary() bool method that says so.
func Temporary(err error) bool {
	var t interface{ Temporary() bool }
	return errors.Is(err, context.DeadlineExceeded) || errors.As(err, &t) && t.Temporary()
}

// WithCodec returns the store with its payloads written and read by c: what
// RunInline uses in place of JSON.
func WithCodec(s InlineStore, c Codec) InlineStore { return codedStore{s, c} }

// CodecOf is the codec of a store made by WithCodec, nil for any other.
func CodecOf(s InlineStore) Codec {
	if c, ok := s.(interface{ Codec() Codec }); ok {
		return c.Codec()
	}
	return nil
}

type codedStore struct {
	InlineStore
	codec Codec
}

func (s codedStore) Codec() Codec { return s.codec }
