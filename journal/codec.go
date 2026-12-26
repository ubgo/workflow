package journal

import "context"

// Payload is what a Codec is asked to encode or decode.
type Payload string

const (
	PayloadInput  Payload = "input"
	PayloadOutput Payload = "output"
	PayloadSignal Payload = "signal"
	PayloadError  Payload = "error"
)

// CodecInfo says which payload a Codec handles. It grows by fields. Run is
// fixed for the run's whole life, so a codec may bind a ciphertext to it.
type CodecInfo struct {
	Run     RunID
	Flow    string
	Key     string // the record's key; "" for a run's own input or output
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
