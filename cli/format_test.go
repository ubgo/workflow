package cli

import (
	"encoding/json"
	"strings"
	"testing"
)

// hidden holds raw format characters: a right-to-left override, a
// first-strong isolate and its pop, zero-width space, joiner and no-break
// space, a word joiner and a language tag (U+E0001, above U+FFFF). Printed
// raw, none shows, and the override reverses the text after it.
const hidden = "a\u202eb\u2068c\u2069d\u200be\u200df\u2060g\ufeffh\U000e0001i"

// The escaped form of hidden as clean prints it.
const hiddenClean = `a\u202eb\u2068c\u2069d\u200be\u200df\u2060g\ufeffh\U000e0001i`

// Format characters (bidi, zero-width, the rest of Unicode category Cf)
// are escaped in free text, in tables and in --json, where the JSON still
// decodes to the same string.
func TestFormatCharsEscaped(t *testing.T) {
	if got := clean(hidden); got != hiddenClean {
		t.Fatalf("clean(%q) = %q, want %q", hidden, got, hiddenClean)
	}
	for _, r := range []rune{0x202a, 0x202b, 0x202c, 0x202d, 0x202e, 0x2066, 0x2067, 0x2068, 0x2069, 0x200b, 0x200c, 0x200d, 0x200e, 0x200f, 0x2060, 0xfeff} {
		if got := clean(string(r)); strings.ContainsRune(got, r) {
			t.Errorf("clean(%U) = %q, still raw", r, got)
		}
	}

	quoted, _ := json.Marshal(hidden) // raw characters inside the JSON string
	detail := `{"id":"r_1","flow":"order","status":"changed","pin":1,"attempt":1,"key":` + string(quoted) + `,"error":{"message":` + string(quoted) + `}}`
	_, srv := newFake(t, map[string]answer{
		"GET /runs/r_1": {body: detail},
		"GET /runs":     {body: `{"runs":[{"id":"r_1","flow":` + string(quoted) + `,"status":"changed"}]}`},
	})
	for _, args := range [][]string{{"inspect", "r_1"}, {"runs"}} {
		_, out, errw := runCLI(t, srv, nil, args...)
		if strings.ContainsAny(out+errw, "\u202e\u2068\u2069\u200b\u200d\u2060\ufeff\U000e0001") {
			t.Errorf("%q printed a format character raw: %q", args, out+errw)
		}
		if !strings.Contains(out, hiddenClean) {
			t.Errorf("%q does not show the escaped text: %q", args, out)
		}
	}

	_, out, _ := runCLI(t, srv, nil, "--json", "inspect", "r_1")
	if strings.ContainsAny(out, "\u202e\u2068\u2069\u200b\u200d\u2060\ufeff\U000e0001") {
		t.Errorf("--json printed a format character raw: %q", out)
	}
	var got struct{ Key string }
	if err := json.Unmarshal([]byte(out), &got); err != nil || got.Key != hidden {
		t.Errorf("--json no longer decodes to the same text: %q, %v", got.Key, err)
	}
}
