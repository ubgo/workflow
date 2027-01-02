package journal

import (
	"context"
	"errors"
	"slices"
)

// JSONCodec is the name of the codec every host has. A payload saved with no
// codec name is its.
const JSONCodec = "json"

// Payload is what a Codec is asked to encode or decode.
type Payload string

const (
	PayloadInput  Payload = "input"  // the input of a run or a call
	PayloadOutput Payload = "output" // the result of a run or a call, and a run's progress
	PayloadSignal Payload = "signal" // what a signal carries
)

// CodecInfo says which payload a Codec handles. It grows by fields. Run, RunKey
// and Flow never change while the run lives, so a codec may bind a ciphertext to
// them. Key may: a signal has none, and a record may move.
type CodecInfo struct {
	Run     RunID             // the run the payload belongs to: for a child's input or result, the child
	RunKey  string            // the key the run was created with; "" when it has none
	Flow    string            // the run's flow
	Key     string            // the record's key; "" for a signal, and for a run's own input, output or progress
	Payload Payload           // which payload of it
	Labels  map[string]string // the run's labels
}

// Codec turns values into saved bytes and back. JSON is the default; an
// encrypting codec wraps another. A codec that asks a key service hands on the
// ctx it is given: in the engine it ends one lease after the call began at the
// latest (engine.Lease). RunInline has no lease and sets no time, but for the
// Timeout of the call that is worked on, so there such a codec sets its own. Passes that
// run side by side use one Codec, so it must be safe for that.
//
// An error that is Temporary, or a MissingKeyError, says that a later try or
// another host may do it. Any other error is final.
type Codec interface {
	// Name is saved beside each payload, and says later who can read it: a
	// host opens a payload only with its own codec of that name, or as JSON.
	// So a codec keeps its name for as long as its payloads are kept. It is UTF-8 of 1
	// to 128 bytes with no control character, such as a line end: with any other name a
	// run, a worker and a send are refused with ErrMisuse before anything happens. The same
	// holds for KeyHashID, which may be empty.
	Name() string
	// Marshal encodes v, which the library passes as JSON that is ready
	// (json.RawMessage).
	Marshal(ctx context.Context, info CodecInfo, v any) ([]byte, error)
	// Unmarshal decodes into the pointer v what Marshal made. info names the
	// run that the payload was made for.
	Unmarshal(ctx context.Context, info CodecInfo, b []byte, v any) error
}

// KeyHasher is an optional interface of a Codec that hashes. With it, every
// hash that could reveal an input (the input fingerprints and the hashes
// inside keys) is keyed, so a copy of the store cannot be used to test
// guesses.
//
// A codec that ever changes its hash key implements KeyHolder too. A worker whose
// codec is only a KeyHasher claims the runs under the key now in use (KeyHashID)
// and leaves those under a retired one waiting.
type KeyHasher interface {
	// KeyHashID names the hash key new runs use.
	KeyHashID() string
	// KeyHash is HMAC-SHA-256 of b under the named key, a retired one
	// included.
	KeyHash(ctx context.Context, keyID string, b []byte) ([]byte, error)
}

// KeyHolder is an optional interface of a Codec whose payloads and hashes name
// the key they were made with. A worker asks it which runs it can work on. A codec
// with more than one key needs it, and so does one that returns a
// MissingKeyError: without it a run under a retired key, or one that was given
// back for a key, is claimed by no worker, also when the key is there.
type KeyHolder interface {
	// Holds reports whether the codec has a key, in use or retired: need is
	// "seal:<key id>" or "hash:<key id>" (NeedSeal, NeedHash), or whatever Need
	// the codec puts in a MissingKeyError. The hash key that KeyHashID names
	// counts as there, also when Holds says no to it.
	//
	// It is asked in the middle of a claim, maybe inside a transaction and by
	// several goroutines at once. So it answers from memory: no key service, no
	// database. A key that comes later is found by the next claim.
	Holds(need string) bool
}

// MissingKeyError is what a host lacks to read or match a run: another host may
// have it, so the run is given back and not stopped. When the key was lacked to
// read or to hash, only a worker whose codec has Need claims the run from then
// on: a codec that returns this error for a key says in KeyHolder.Holds which
// keys it has.
type MissingKeyError struct {
	// Need is "codec:<name>", "seal:<key id>" or "hash:<key id>", and follows the rule of
	// Codec.Name after the colon. An engine logs any other and gives the run back without
	// it, so any worker may claim the run.
	Need string
}

// Error names what is missing.
func (e *MissingKeyError) Error() string {
	return "workflow: this host does not hold " + e.Need
}

// Temporary reports whether a codec's failure may pass on its own: a deadline,
// or an error with a Temporary() bool method that says so. Of several joined errors one
// that says so is enough.
func Temporary(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || saysTemporary(err)
}

// saysTemporary asks each of several joined errors: errors.As would ask the first that has
// the method alone. An error answers for those it wraps.
func saysTemporary(err error) bool {
	type temporary = interface{ Temporary() bool }
	if e, ok := err.(temporary); ok {
		return e.Temporary()
	}
	if e, ok := err.(interface{ As(target any) bool }); ok {
		var t temporary
		if e.As(&t) {
			return t.Temporary()
		}
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		return saysTemporary(e.Unwrap())
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(e.Unwrap(), saysTemporary)
	}
	return false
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
