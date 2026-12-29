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
// holds: a run id, instance, status, kind, flow, call key or source.
//
// The engine makes the first four, far below it, and a write with one past
// it is refused with workflow.ErrMisuse. The last three hold names a caller
// gives (StartRequest.Source and Flow, a signal's name in a call key), which
// the engine does not bound in every case, and a run is never kept out of
// the history over one: a name that does not fit is cleaned and cut (fit).
const KeyLimit = 512

// fit makes a caller's name one an indexed column holds. A name of UTF-8
// text without NUL, up to KeyLimit bytes, is kept as it is. Any other has
// its invalid bytes and NULs made U+FFFD and is cut between two characters,
// and ends in "~" and the SHA-256 of the original: two names that differ
// stay apart, and the same name always comes to the same text, so a filter
// or a retention rule for the original still finds it.
func fit(s string) string {
	if len(s) <= KeyLimit && utf8.ValidString(s) && strings.IndexByte(s, 0) < 0 {
		return s
	}
	end := "~" + digest(s)
	c := clean(s)
	n := min(len(c), KeyLimit-len(end))
	for n > 0 && n < len(c) && !utf8.RuneStart(c[n]) {
		n--
	}
	return c[:n] + end
}

func fitRun(r recorder.Run) recorder.Run {
	r.Flow, r.Source = fit(r.Flow), fit(r.Source)
	return r
}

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
	return checkKeys("run id", string(r.ID), "instance", r.Instance, "status", string(r.Status))
}

func checkCall(c recorder.Call) error {
	return checkKeys("run id", string(c.Run), "instance", c.Instance, "kind", string(c.Kind), "status", string(c.Status))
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
