package hostkit

import (
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow/journal"
)

// namedCodec is a codec of an app's own, of which only the names are asked.
type namedCodec struct {
	journal.Codec
	journal.KeyHasher
	name, id string
}

func (c namedCodec) Name() string      { return c.name }
func (c namedCodec) KeyHashID() string { return c.id }

// TestCodecNamesAreOneShortLine: a store keeps the name of a codec and the id of a key as
// one line of several, in an index. So a longer one, or one of two lines, is refused.
func TestCodecNamesAreOneShortLine(t *testing.T) {
	long := strings.Repeat("k", 128)
	for name, c := range map[string]struct {
		text string
		good bool
	}{
		"plain":       {"k1", true},
		"a space":     {"key 1", true},
		"the longest": {long, true},
		"too long":    {long + "k", false},
		"a line end":  {"k1\n", false},
		"a CR":        {"k1\r", false},
		"zero byte":   {"k\x001", false},
		"not UTF-8":   {"k\xff", false},
	} {
		for what, err := range map[string]error{
			"name": CheckCodec(namedCodec{name: c.text}),
			"id":   CheckCodec(namedCodec{name: "own", id: c.text}),
			"need": CheckNeed(journal.NeedCodec(c.text)),
		} {
			if c.good != (err == nil) || err != nil && !errors.Is(err, journal.ErrMisuse) {
				t.Errorf("%s, as the %s: %v", name, what, err)
			}
		}
	}
	if err := CheckCodec(namedCodec{}); !errors.Is(err, journal.ErrMisuse) {
		t.Errorf("no name: %v", err)
	}
}
