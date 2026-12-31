package cli

import (
	"encoding/json"
	"strings"
	"testing"
)

// evil is a server string that, printed raw, would set the clipboard
// (OSC 52), ring the bell, clear the screen and start an 8-bit CSI.
const evil = `\u001b]52;c;eA==\u0007\u001b[2J\u009b31m`

// Every server string the cli prints outside --json is escaped: no ESC,
// BEL or C1 control reaches the terminal, in tables, in free text or in
// an error answer; --json prints the server's answer unchanged.
func TestServerTextEscaped(t *testing.T) {
	detail := `{"id":"r_1` + evil + `","flow":"order","status":"changed","pin":1,"attempt":1,"key":"k` + evil + `",
"labels":{"team` + evil + `":"shop` + evil + `"},
"error":{"message":"bad` + evil + `","code":"changed` + evil + `"},
"history":true,"calls":[{"key":"reserve#0` + evil + `","kind":"run","status":"done","attempt":1,"tries":1,"error":{"message":"call` + evil + `"}}],
"advice":{"summary":"sum` + evil + `","steps":[{"title":"title` + evil + `","detail":"detail` + evil + `","supported":true}]}}`
	_, srv := newFake(t, map[string]answer{
		"GET /runs/r_1": {body: detail},
		"GET /runs":     {body: `{"runs":[{"id":"r_1","flow":"order` + evil + `","status":"changed","error":{"message":"boom` + evil + `"}}],"next":"r_1` + evil + `"}`},
		"GET /changed":  {body: `{"runs":[{"id":"r_1","flow":"order","status":"changed","error":{"message":"boom` + evil + `"}}]}`},
		"GET /health":   {status: 500, body: `{"error":{"code":"internal` + evil + `","message":"down` + evil + `"}}`},
	})
	for _, args := range [][]string{{"inspect", "r_1"}, {"runs"}, {"changed"}, {"health"}} {
		_, out, errw := runCLI(t, srv, nil, args...)
		for _, s := range []string{out, errw} {
			if strings.ContainsAny(s, "\x1b\x07\u009b") {
				t.Errorf("%q printed a control character: %q", args, s)
			}
		}
		if !strings.Contains(out+errw, `\x1b]52;c;eA==\x07\x1b[2J\u009b31m`) {
			t.Errorf("%q does not show the escaped text: %q %q", args, out, errw)
		}
	}
	_, out, _ := runCLI(t, srv, nil, "--json", "inspect", "r_1")
	if out != strings.TrimSpace(detail)+"\n" {
		t.Errorf("--json changed the answer: %q", out)
	}
}

// escapeText escapes C0, DEL, C1 and bytes that are not UTF-8, and leaves
// other text, non-ASCII letters included, as it is.
func TestEscapeText(t *testing.T) {
	for in, want := range map[string]string{
		"plain café ✓":  "plain café ✓",
		"a\tb\nc\rd":    `a\tb\nc\rd`,
		"\x00\x1b\x7f":  `\x00\x1b\x7f`,
		"\u0080\u009f":  `\u0080\u009f`,
		"\xff":          `\xff`,
		"\u00a0x\u0100": "\u00a0x\u0100",
	} {
		if got := escapeText(in); got != want {
			t.Errorf("escapeText(%q) = %q, want %q", in, got, want)
		}
	}
}

// hidden holds raw format characters: a right-to-left override, a
// first-strong isolate and its pop, zero-width space, joiner and no-break
// space, a word joiner and a language tag (U+E0001, above U+FFFF). Printed
// raw, none shows, and the override reverses the text after it.
const hidden = "a\u202eb\u2068c\u2069d\u200be\u200df\u2060g\ufeffh\U000e0001i"

// The escaped form of hidden as escapeText prints it.
const hiddenEscaped = `a\u202eb\u2068c\u2069d\u200be\u200df\u2060g\ufeffh\U000e0001i`

// Format characters (bidi, zero-width, the rest of Unicode category Cf)
// are escaped in free text, in tables and in --json, where the JSON still
// decodes to the same string.
func TestFormatCharsEscaped(t *testing.T) {
	if got := escapeText(hidden); got != hiddenEscaped {
		t.Fatalf("escapeText(%q) = %q, want %q", hidden, got, hiddenEscaped)
	}
	for _, r := range []rune{0x202a, 0x202b, 0x202c, 0x202d, 0x202e, 0x2066, 0x2067, 0x2068, 0x2069, 0x200b, 0x200c, 0x200d, 0x200e, 0x200f, 0x2060, 0xfeff} {
		if got := escapeText(string(r)); strings.ContainsRune(got, r) {
			t.Errorf("escapeText(%U) = %q, still raw", r, got)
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
		if !strings.Contains(out, hiddenEscaped) {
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

// --json escapes DEL, the C1 controls and bytes that are not UTF-8, and
// stays the same JSON.
func TestEscapeJSON(t *testing.T) {
	body := "{\"id\":\"r_1\",\"flow\":\"o\u009b31m\u0085\x7f\xffk\",\"status\":\"changed\",\"history\":false}"
	_, srv := newFake(t, map[string]answer{"GET /runs/r_1": {body: body}})
	code, out, errw := runCLI(t, srv, nil, "--json", "inspect", "r_1")
	if code != ExitOK {
		t.Fatalf("exit %d %s", code, errw)
	}
	if strings.ContainsAny(out, "\u009b\u0085\x7f") || strings.Contains(out, "\xff") {
		t.Fatalf("raw control in --json: %q", out)
	}
	var got, want map[string]any
	if json.Unmarshal([]byte(out), &got) != nil || json.Unmarshal([]byte(strings.ToValidUTF8(body, "\ufffd")), &want) != nil || got["flow"] != want["flow"] {
		t.Fatalf("--json is not the same JSON: %q", out)
	}
}
