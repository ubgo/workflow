package cli

import (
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

// clean escapes C0, DEL, C1 and bytes that are not UTF-8, and leaves
// other text, non-ASCII letters included, as it is.
func TestClean(t *testing.T) {
	for in, want := range map[string]string{
		"plain café ✓":  "plain café ✓",
		"a\tb\nc\rd":    `a\tb\nc\rd`,
		"\x00\x1b\x7f":  `\x00\x1b\x7f`,
		"\u0080\u009f":  `\u0080\u009f`,
		"\xff":          `\xff`,
		"\u00a0x\u0100": "\u00a0x\u0100",
	} {
		if got := clean(in); got != want {
			t.Errorf("clean(%q) = %q, want %q", in, got, want)
		}
	}
}
