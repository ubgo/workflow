package sqlstore

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// stringArgs are ids as arguments.
func stringArgs(ids []string) []any {
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = id
	}
	return out
}

func runArgs(ids []journal.RunID) []any {
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = string(id)
	}
	return out
}

// marks is n placeholders.
func marks(n int) string { return strings.TrimSuffix(strings.Repeat("?, ", n), ", ") }

func runIDs(ids []string) []journal.RunID {
	out := make([]journal.RunID, len(ids))
	for i, id := range ids {
		out[i] = journal.RunID(id)
	}
	return out
}

// hashKey is the sha256 of parts joined by NUL, in hex: a fixed-size name
// for a key of any length.
func hashKey(parts ...string) string {
	h := sha256.New()
	for i, p := range parts {
		if i > 0 {
			h.Write([]byte{0})
		}
		h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil))
}
