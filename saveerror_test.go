package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// A flow may join the errors of two calls whose results did not decode: the saved
// text quotes neither value, also when one text is a part of the other.
func TestASavedErrorQuotesNoValue(t *testing.T) {
	short, long := errors.New("cannot parse Jane"), errors.New("cannot parse Jane Roe, 1980")
	var n struct{ N int8 }
	number := json.Unmarshal([]byte(`{"N":4711}`), &n)
	for name, err := range map[string]error{
		"one":    decodeError("the input", "a", "b", long),
		"joined": errors.Join(decodeError("x#0", "a", "b", short), fmt.Errorf("then: %w", decodeError("y#0", "a", "b", long))),
		"number": decodeError("z#0", "a", "b", number),
	} {
		s := saveError(nil, err)
		for _, secret := range []string{"Jane", "Roe", "1980", "4711"} {
			if strings.Contains(s.Msg, secret) {
				t.Errorf("%s: the saved text quotes %s: %s", name, secret, s.Msg)
			}
		}
		if !strings.Contains(s.Msg, "read by b: ") || !errors.Is(err, ErrDecode) {
			t.Errorf("%s: %s", name, s.Msg)
		}
	}
}
