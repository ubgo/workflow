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

// NewPassID returns a fresh pass id: a host makes one for each pass it
// starts (each claim of a run), so the notices and hook calls of two passes
// of one run never share it, even when they overlap. It is random and never
// made from the lease, whose token fences writes and stays secret.
func NewPassID() string { return "p_" + randomHex() }

func randomHex() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // never fails: crypto/rand ends the program itself when the system has no randomness
	return hex.EncodeToString(b[:])
}
