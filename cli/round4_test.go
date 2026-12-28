package cli

import (
	"encoding/json"
	"strings"
	"testing"
)

// --json escapes DEL, the C1 controls and bytes that are not UTF-8, and
// stays the same JSON.
func TestJSONSafe(t *testing.T) {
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

// An answer that is only printed under --json is still checked to be JSON.
func TestWriteAnswerMustBeJSON(t *testing.T) {
	_, srv := newFake(t, map[string]answer{
		"POST /pause":                         {body: "\x1b[2J not json"},
		"POST /schedules/order/nightly/pause": {body: "nope"},
		"DELETE /schedules/order/nightly":     {body: "{"},
		"POST /flows/order/version":           {body: "]"},
	})
	for _, args := range [][]string{
		{"--json", "pause", "--queue", "mail"},
		{"--json", "schedule", "order", "nightly", "pause"},
		{"--json", "schedule", "order", "nightly", "delete"},
		{"--json", "version", "set", "order", "2"},
	} {
		code, out, errw := runCLI(t, srv, nil, args...)
		if code != ExitError || out != "" || !strings.Contains(errw, "not JSON") {
			t.Errorf("%q: exit %d out %q err %q", args, code, out, errw)
		}
	}
}

// One run's change refuses --limit, as it refuses the other filters.
func TestOneRunRefusesLimit(t *testing.T) {
	f, srv := newFake(t, map[string]answer{"POST /runs/r_1/cancel": {body: `{"ok":true}`}})
	for _, op := range []string{"cancel", "resume"} {
		if code, _, errw := runCLI(t, srv, nil, op, "r_1", "--limit", "5"); code != ExitUsage || !strings.Contains(errw, "--limit") {
			t.Errorf("%s --limit: exit %d %s", op, code, errw)
		}
	}
	if n := len(f.got); n != 0 {
		t.Fatalf("%d requests sent", n)
	}
}

// inspect says when calls are left out and how to see them.
func TestInspectPagesCalls(t *testing.T) {
	f, srv := newFake(t, map[string]answer{
		"GET /runs/r_1": {body: `{"id":"r_1","flow":"o","status":"done","history":true,"calls":[{"key":"a#0","kind":"run","status":"done"}],"callsTotal":120,"callsNext":50}`},
	})
	code, out, errw := runCLI(t, srv, nil, "inspect", "r_1", "--calls-from", "50", "--calls-limit", "10")
	if code != ExitOK || !strings.Contains(out, "calls 1 to 1 of 120") || !strings.Contains(out, "more calls: --calls-from 50") {
		t.Fatalf("exit %d %s %s", code, out, errw)
	}
	if s := f.last(t); !strings.Contains(s.query, "calls_from=50") || !strings.Contains(s.query, "calls_limit=10") {
		t.Fatalf("request %+v", s)
	}
}

// "." and ".." are refused as ids, flows and names, before any request.
func TestDotSegmentsRefused(t *testing.T) {
	f, srv := newFake(t, map[string]answer{})
	for _, args := range [][]string{
		{"inspect", ".."}, {"cancel", "."}, {"schedule", "..", "nightly"}, {"schedule", "order", ".", "pause"}, {"version", "show", ".."},
	} {
		if code, _, errw := runCLI(t, srv, nil, args...); code != ExitUsage || !strings.Contains(errw, "is not a run id") {
			t.Errorf("%q: exit %d %s", args, code, errw)
		}
	}
	if len(f.got) != 0 {
		t.Fatalf("%d requests sent", len(f.got))
	}
}
