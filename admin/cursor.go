package admin

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"github.com/ubgo/workflow"
)

// cursorPrefix marks a sealed list cursor. With an Authorize every next is
// the last row read, sealed, and only a sealed cursor this server made is
// accepted: a plain id as after would let a caller probe where hidden runs
// are (whether a next follows a guessed id).
const cursorPrefix = "c."

// cursorData binds a sealed cursor to its use.
var cursorData = []byte("ubgo/workflow/admin list cursor v1")

// errCursor is a cursor this handler did not seal (another key, a typo).
var errCursor = errors.New("the page cursor is not one this server made: start from the first page")

// cursorSealer seals and opens list cursors with AES-GCM under one key. A
// nil sealer leaves cursors plain.
type cursorSealer struct {
	aead cipher.AEAD
}

// MinCursorKey is the shortest key WithCursorKey accepts.
const MinCursorKey = 32

// newCursorSealer derives the cipher from key, which must be at least
// MinCursorKey bytes.
func newCursorSealer(key []byte) (*cursorSealer, error) {
	if len(key) < MinCursorKey {
		return nil, fmt.Errorf("%w: admin: WithCursorKey needs a secret key of at least %d bytes, got %d", workflow.ErrMisuse, MinCursorKey, len(key))
	}
	sum := sha256.Sum256(key)
	block, err := aes.NewCipher(sum[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &cursorSealer{aead: aead}, nil
}

// seal is id as an opaque cursor; with no sealer (no Authorize, so no list
// is ever answered) it is id.
func (c *cursorSealer) seal(id workflow.RunID) (workflow.RunID, error) {
	if c == nil {
		return id, nil
	}
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	out := c.aead.Seal(nonce, nonce, []byte(id), cursorData)
	return workflow.RunID(cursorPrefix + base64.RawURLEncoding.EncodeToString(out)), nil
}

// open is the run id a cursor names: "" is the first page, a sealed cursor
// this sealer made is opened, and anything else, a plain run id included,
// is errCursor. With no sealer the value is taken as it is. A valid cursor
// may be sent again (replayed): it names only a position its holder was
// already given.
func (c *cursorSealer) open(s string) (workflow.RunID, error) {
	if c == nil || s == "" {
		return workflow.RunID(s), nil
	}
	rest, sealed := strings.CutPrefix(s, cursorPrefix)
	if !sealed {
		return "", errCursor
	}
	b, err := base64.RawURLEncoding.DecodeString(rest)
	n := c.aead.NonceSize()
	if err != nil || len(b) < n {
		return "", errCursor
	}
	id, err := c.aead.Open(nil, b[:n], b[n:], cursorData)
	if err != nil {
		return "", errCursor
	}
	return workflow.RunID(id), nil
}
