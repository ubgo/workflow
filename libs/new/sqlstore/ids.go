package sqlstore

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// stringArgs are ids as the arguments of a statement.
func stringArgs[T ~string](ids []T) []any {
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = string(id)
	}
	return out
}

// inChunks calls fn for each lockChunk of ids: in is what stands in the
// brackets of the statement's IN, args are the ids in it.
func inChunks[T ~string](ids []T, fn func(in string, args []any) error) error {
	for part := range slices.Chunk(ids, lockChunk) {
		if err := fn(marks(len(part)), stringArgs(part)); err != nil {
			return err
		}
	}
	return nil
}

// marks is n placeholders.
func marks(n int) string { return strings.TrimSuffix(strings.Repeat("?, ", n), ", ") }

// runIDs are ids read as text.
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
