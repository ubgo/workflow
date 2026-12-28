package admin

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"

	"github.com/ubgo/workflow"
)

// cursorPrefix marks a sealed list cursor: a page that stops on a run the
// caller may not see carries that run's id sealed, so the next page can
// start after it without the answer naming it.
const cursorPrefix = "c."

// cursorData binds a sealed cursor to its use.
var cursorData = []byte("ubgo/workflow/admin list cursor v1")

// errCursor is a cursor this handler did not seal (another key, a typo).
var errCursor = errors.New("the page cursor is not one this server made: start from the first page")

// cursorSealer seals and opens list cursors with AES-GCM under one key.
type cursorSealer struct {
	aead cipher.AEAD
}

// newCursorSealer derives the cipher from key (any length; nil: a random
// key, so cursors work only on this handler).
func newCursorSealer(key []byte) (*cursorSealer, error) {
	if key == nil {
		key = make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, err
		}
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

// seal is id as an opaque cursor.
func (c *cursorSealer) seal(id workflow.RunID) (workflow.RunID, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	out := c.aead.Seal(nonce, nonce, []byte(id), cursorData)
	return workflow.RunID(cursorPrefix + base64.RawURLEncoding.EncodeToString(out)), nil
}

// open is the run id a cursor names: a plain id is itself, a sealed one is
// opened, anything else is errCursor.
func (c *cursorSealer) open(s string) (workflow.RunID, error) {
	rest, sealed := strings.CutPrefix(s, cursorPrefix)
	if !sealed {
		return workflow.RunID(s), nil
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
