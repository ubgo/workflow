package sqlrecorder

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

// KeyLimit is the most bytes a column that is part of a key or an index
// holds: a run id, flow, instance, call key, status, kind or source. The
// engine keeps every one far below it (an author's run key is at most 255
// bytes, a flow name or call id 128), so only a write made by hand can pass
// it, and the store refuses that write with workflow.ErrMisuse rather than
// let the database cut or refuse it.
const KeyLimit = 512

// checkKeys refuses key values a column could not hold exactly: too long,
// not UTF-8, or with a NUL byte (which Postgres text cannot hold).
func checkKeys(pairs ...string) error {
	for i := 0; i+1 < len(pairs); i += 2 {
		name, v := pairs[i], pairs[i+1]
		switch {
		case len(v) > KeyLimit:
			return fmt.Errorf("%w: sqlrecorder: %s is %d bytes, the limit is %d", workflow.ErrMisuse, name, len(v), KeyLimit)
		case !utf8.ValidString(v) || strings.IndexByte(v, 0) >= 0:
			return fmt.Errorf("%w: sqlrecorder: %s %q is not UTF-8 text without NUL", workflow.ErrMisuse, name, v)
		}
	}
	return nil
}

func checkRun(r recorder.Run) error {
	return checkKeys("run id", string(r.ID), "flow", r.Flow, "instance", r.Instance, "status", string(r.Status), "source", r.Source)
}

func checkCall(c recorder.Call) error {
	return checkKeys("run id", string(c.Run), "instance", c.Instance, "call key", c.Key, "kind", string(c.Kind),
		"status", string(c.Status))
}

// clean makes free text one every database stores: invalid UTF-8 and NUL
// bytes become U+FFFD. It is for text that is shown, never for keys.
func clean(s string) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	return strings.ReplaceAll(s, "\x00", "\uFFFD")
}

// digest is the hex SHA-256 of a label key or value: the labels table
// indexes digests, so a label of any length and any case is found exactly.
func digest(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}
