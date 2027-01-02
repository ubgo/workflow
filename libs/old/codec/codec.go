package codec

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Keys are an encrypting codec's keys. The first of each list is the one in
// use; the others are retired, kept only to read what they wrote.
type Keys struct {
	Seal []Key // for AES-256-GCM: each Secret is 32 bytes
	Hash []Key // for HMAC-SHA-256: each Secret is at least 32 bytes, and never a seal key's
}

// Key is one named secret. ID is 1 to 32 letters, digits, '-', '_' and '.',
// unique in its list. It is written in front of each payload, so an ID is never
// used again for another secret.
type Key struct {
	ID     string // names the secret in front of each payload
	Secret []byte // the secret itself, which no print of a Key shows
}

// String leaves the secret out, so that a key printed by mistake shows none.
func (k Key) String() string { return "key " + k.ID }

// GoString is String.
func (k Key) GoString() string { return k.String() }

// Format is String for every verb, also for one like %d or %x that never asks String.
func (k Key) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, k.String()) }

// MarshalJSON leaves the secret out too, for a logger that writes JSON.
func (k Key) MarshalJSON() ([]byte, error) { return json.Marshal(map[string]string{"ID": k.ID}) }

const (
	format    = 1 // of a payload: this byte, the key id's length, the key id, the nonce, the sealed bytes
	sealSize  = 32
	hashSize  = 32
	maxID     = 32
	nonceSize = 12
)

type encrypted struct {
	inner workflow.Codec
	seal  []sealKey
	hash  []Key
}

// String names the codec and shows no key.
func (c *encrypted) String() string { return c.Name() }

// GoString is String.
func (c *encrypted) GoString() string { return c.Name() }

// Format is String for every verb, as a Key's.
func (c *encrypted) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, c.Name()) }

type sealKey struct {
	id   string
	aead cipher.AEAD
}

// Encrypted wraps inner: Marshal encodes with inner and seals the bytes,
// Unmarshal opens them and decodes with inner. A payload opens only in the run
// it was sealed for, or in a run of the same key. The codec implements
// workflow.KeyHasher and journal.KeyHolder. Keys that break the rules above are
// refused here, with ErrMisuse.
func Encrypted(inner workflow.Codec, keys Keys) (workflow.Codec, error) {
	if inner == nil {
		return nil, fmt.Errorf("%w: codec.Encrypted needs a codec to wrap", workflow.ErrMisuse)
	}
	if err := check("Seal", keys.Seal, func(n int) bool { return n == sealSize }, "32 bytes"); err != nil {
		return nil, err
	}
	if err := check("Hash", keys.Hash, func(n int) bool { return n >= hashSize }, "at least 32 bytes"); err != nil {
		return nil, err
	}
	c := &encrypted{inner: inner}
	for _, k := range keys.Seal {
		for _, h := range keys.Hash {
			if bytes.Equal(k.Secret, h.Secret) {
				return nil, fmt.Errorf("%w: seal %s and hash %s are one secret: use two", workflow.ErrMisuse, k, h)
			}
		}
		block, err := aes.NewCipher(k.Secret)
		if err != nil {
			return nil, err
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, err
		}
		c.seal = append(c.seal, sealKey{k.ID, aead})
	}
	for _, h := range keys.Hash {
		c.hash = append(c.hash, Key{h.ID, bytes.Clone(h.Secret)})
	}
	return c, nil
}

func check(list string, keys []Key, size func(int) bool, want string) error {
	if len(keys) == 0 {
		return fmt.Errorf("%w: Keys.%s is empty", workflow.ErrMisuse, list)
	}
	seen := map[string]bool{}
	for _, k := range keys {
		switch {
		case !validID(k.ID):
			return fmt.Errorf("%w: Keys.%s: id %q: use 1 to %d letters, digits, '-', '_' and '.'", workflow.ErrMisuse, list, k.ID, maxID)
		case seen[k.ID]:
			return fmt.Errorf("%w: Keys.%s: two keys have the id %q", workflow.ErrMisuse, list, k.ID)
		case !size(len(k.Secret)):
			return fmt.Errorf("%w: Keys.%s: the secret of %s has %d bytes, want %s", workflow.ErrMisuse, list, k, len(k.Secret), want)
		}
		seen[k.ID] = true
	}
	return nil
}

func validID(id string) bool {
	return id != "" && len(id) <= maxID && strings.IndexFunc(id, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.')
	}) < 0
}

// Name stays the same when a key rotates: each payload names its own.
func (c *encrypted) Name() string { return "aes256gcm+" + c.inner.Name() }

func (c *encrypted) Marshal(ctx context.Context, info workflow.CodecInfo, v any) ([]byte, error) {
	plain, err := c.inner.Marshal(ctx, info, v)
	if err != nil {
		return nil, err
	}
	k := c.seal[0]
	head := append([]byte{format, byte(len(k.id))}, k.id...)
	nonce := make([]byte, nonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return k.aead.Seal(append(bytes.Clone(head), nonce...), nonce, plain, bound(head, info)), nil
}

// bound is what a payload is sealed to beside its secret: its own header, and
// the run it belongs to: the flow's name, then the run's key. A signal sent to a
// key is sealed before the store decides which run of that key takes it, so a run
// is known by its id only when it has no key.
func bound(head []byte, info workflow.CodecInfo) []byte {
	who := info.RunKey
	if who == "" {
		who = string(info.Run)
	}
	out := append(bytes.Clone(head), info.Flow...)
	out = append(out, 0) // no name of a flow holds it, so no flow and key read as another pair
	return append(out, who...)
}

var errFormat = errors.New("codec: these bytes were not sealed by this codec")

func (c *encrypted) Unmarshal(ctx context.Context, info workflow.CodecInfo, b []byte, v any) error {
	if len(b) < 2 || b[0] != format || len(b) < 2+int(b[1])+nonceSize {
		return errFormat
	}
	head := b[:2+int(b[1])]
	id := string(head[2:])
	nonce, sealed := b[len(head):len(head)+nonceSize], b[len(head)+nonceSize:]
	if !validID(id) {
		return errFormat
	}
	for _, k := range c.seal {
		if k.id != id {
			continue
		}
		plain, err := k.aead.Open(nil, nonce, sealed, bound(head, info))
		if err != nil {
			return fmt.Errorf("codec: a payload sealed under key %s does not open: it was changed, or belongs to another run", id)
		}
		return c.inner.Unmarshal(ctx, info, plain, v)
	}
	return &journal.MissingKeyError{Need: journal.NeedSeal(id)}
}

// KeyHashID implements workflow.KeyHasher.
func (c *encrypted) KeyHashID() string { return c.hash[0].ID }

// KeyHash implements workflow.KeyHasher.
func (c *encrypted) KeyHash(_ context.Context, id string, b []byte) ([]byte, error) {
	for _, k := range c.hash {
		if k.ID == id {
			m := hmac.New(sha256.New, k.Secret)
			m.Write(b)
			return m.Sum(nil), nil
		}
	}
	return nil, &journal.MissingKeyError{Need: journal.NeedHash(id)}
}

// Holds implements journal.KeyHolder.
func (c *encrypted) Holds(need string) bool {
	for _, k := range c.seal {
		if journal.NeedSeal(k.id) == need {
			return true
		}
	}
	for _, k := range c.hash {
		if journal.NeedHash(k.ID) == need {
			return true
		}
	}
	return false
}
