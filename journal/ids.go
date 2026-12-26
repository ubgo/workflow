package journal

import (
	"crypto/rand"
	"encoding/hex"
)

// RunID names one run: "r_" and 32 hex digits when the library made it.
type RunID string

// NewRunID returns a fresh run id of 128 random bits.
func NewRunID() RunID { return RunID("r_" + randomHex()) }

// NewInstanceID returns a fresh instance id, the base of every key a run
// hands outside. Only the host that creates a run makes one; no person ever
// chooses it, so two runs never share a key whatever they are named.
func NewInstanceID() string { return "i_" + randomHex() }

func randomHex() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // never fails: crypto/rand ends the program itself when the system has no randomness
	return hex.EncodeToString(b[:])
}
