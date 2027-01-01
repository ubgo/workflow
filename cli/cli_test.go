package cli

import (
	"encoding/json"
	"strings"
	"testing"
)

// Every command sends the method, path, query and body the API wants.
func TestRequests(t *testing.T) {
	ok := answer{body: `{"ok":true,"run":{"id":"r_1","status":"queued"}}`}
	f, srv := newFake(t, map[string]answer{
		"GET /runs":                             {body: `{"runs":[{"id":"r_1","flow":"order","status":"changed","error":{"message":"boom"}}],"next":"r_1"}`},
		"GET /changed":                          {body: `{"runs":[]}`},
		"GET /failures":                         {body: `{"runs":[]}`},
		"GET /features":                         {body: `{"operations":[{"operation":"nodes","supported":false,"missing":"nodes"}]}`},
		"POST /runs/r_1/cancel":                 ok,
		"POST /runs/r_1/resume":                 ok,
		"POST /runs/r_1/reset":                  ok,
		"GET /runs/r_1/reset-plan":              {body: `{"mark":"m1","from":"~start","attempt":2,"again":[{"key":"reserve#0","kind":"run","status":"done","noKey":true,"signal":"ok#0"}],"kept":[],"unknown":["ship#0"],"raises":["charge"]}`},
		"POST /runs/r_1/move":                   ok,
		"POST /runs/r_1/send":                   ok,
		"POST /runs/resume":                     {body: `{"matched":3,"changed":0,"dryRun":true}`},
		"POST /runs/cancel":                     {body: `{"matched":2,"changed":1,"failed":1}`},
		"POST /runs/prune":                      {body: `{"pruned":4}`},
		"POST /pause":                           {body: `{"ok":true}`},
		"POST /resume":                          {body: `{"ok":true}`},
		"GET /pauses":                           {body: `{"paused":[{"queue":"mail"}]}`},
		"GET /queues":                           {body: `{"queues":[{"name":"mail","queued":2}],"scanned":2}`},
		"GET /schedules":                        {body: `{"schedules":[{"flow":"order","name":"nightly","expr":"0 3 * * *"}]}`},
		"GET /schedules/order/nightly":          {body: `{"flow":"order","name":"nightly","expr":"0 3 * * *"}`},
		"POST /schedules/order/nightly/pause":   {body: `{"ok":true}`},
		"DELETE /schedules/order/nightly":       {body: `{"ok":true}`},
		"POST /schedules/order/nightly/trigger": {body: `{"ok":true,"run":"r_9"}`},
		"GET /nodes":                            {body: `{"nodes":[{"node":"a","flows":{"order":[1,2]}}]}`},
		"GET /versions":                         {body: `{"versions":[{"flow":"order","pin":1,"runs":2,"served":true}]}`},
		"GET /flows/order/version":              {body: `{"flow":"order","mode":"set","current":2,"ramp":3,"rampPct":10}`},
		"POST /flows/order/version":             {body: `{"ok":true}`},
		"GET /health":                           {body: `{"ok":true}`},
	})
	cases := []struct {
		args              []string
		method, path, qry string
		body              string // JSON the body must equal, "" for none
		out               string
	}{
		{[]string{"runs", "--flow", "order", "--status", "changed,failed", "--label", "a=b", "--limit", "5"}, "GET", "/runs", "flow=order&label=a%3Db&limit=5&status=changed%2Cfailed", "", "more: --after r_1"},
		{[]string{"changed"}, "GET", "/changed", "", "", "RUN"},
		{[]string{"failures", "--after", "r_0"}, "GET", "/failures", "after=r_0", "", "RUN"},
		{[]string{"features"}, "GET", "/features", "", "", "nodes"},
		{[]string{"cancel", "r_1"}, "POST", "/runs/r_1/cancel", "", `{}`, "cancel: r_1 is queued"},
		{[]string{"resume", "r_1"}, "POST", "/runs/r_1/resume", "", `{}`, "resume: r_1 is queued"},
		{[]string{"resume", "--all", "--flow", "order", "--dry-run"}, "POST", "/runs/resume", "", `{"flow":"order","dryRun":true}`, "dry run: 3 runs match"},
		{[]string{"reset", "r_1", "--from", "~start", "--preview"}, "GET", "/runs/r_1/reset-plan", "from=~start", "", "sent again with no key"},
		{[]string{"reset", "r_1", "--from", "charge#0", "--keep-done", "--next-key", "charge#0", "--seen", "m1"}, "POST", "/runs/r_1/reset", "", `{"from":"charge#0","keepDone":true,"dropSignals":false,"nextKey":["charge#0"],"seen":"m1"}`, "reset: r_1"},
		{[]string{"reset", "r_1", "--from", "~start", "--preview"}, "GET", "/runs/r_1/reset-plan", "from=~start", "", "unknown outcome (older attempts): ship#0"},
		{[]string{"reset", "r_1", "--from", "~start", "--preview"}, "GET", "/runs/r_1/reset-plan", "from=~start", "", "unknown outcome (older attempts): ship#0"},
		{[]string{"reset", "r_1", "--from", "~start", "--preview"}, "GET", "/runs/r_1/reset-plan", "from=~start", "", "decline count raised for: charge"},
		{[]string{"reset", "r_1", "--from", "~start", "--preview"}, "GET", "/runs/r_1/reset-plan", "from=~start", "", "takes signal ok#0"},
		{[]string{"reset", "r_1", "--from", "~start", "--preview"}, "GET", "/runs/r_1/reset-plan", "from=~start", "", "--seen m1"},
		{[]string{"send", "r_1", "offer", "-5"}, "POST", "/runs/r_1/send", "", `{"signal":"offer","value":-5}`, "send: r_1"},
		{[]string{"move", "r_1", "2"}, "POST", "/runs/r_1/move", "", `{"version":2}`, "move: r_1"},
		{[]string{"send", "r_1", "approve", "true", "--delivery-id", "d1"}, "POST", "/runs/r_1/send", "", `{"signal":"approve","value":true,"deliveryId":"d1"}`, "send: r_1"},
		{[]string{"prune", "--before", "2026-11-01T00:00:00Z", "--limit", "9"}, "POST", "/runs/prune", "", `{"before":"2026-11-01T00:00:00Z","limit":9}`, "pruned 4"},
		{[]string{"pause", "--queue", "mail"}, "POST", "/pause", "", `{"queue":"mail"}`, "pause: queue mail"},
		{[]string{"unpause", "--flow", "order"}, "POST", "/resume", "", `{"flow":"order"}`, "unpause: flow order"},
		{[]string{"unpause", "--queue", "mail"}, "POST", "/resume", "", `{"queue":"mail"}`, "unpause: queue mail"},
		{[]string{"pause", "--default"}, "POST", "/pause", "", `{"default":true}`, "pause: the default queue"},
		{[]string{"unpause", "--default"}, "POST", "/resume", "", `{"default":true}`, "unpause: the default queue"},
		{[]string{"pauses"}, "GET", "/pauses", "", "", "mail"},
		{[]string{"queues"}, "GET", "/queues", "", "", "mail"},
		{[]string{"schedules"}, "GET", "/schedules", "", "", "nightly"},
		{[]string{"schedule", "order", "nightly"}, "GET", "/schedules/order/nightly", "", "", "0 3 * * *"},
		{[]string{"schedule", "order", "nightly", "pause"}, "POST", "/schedules/order/nightly/pause", "", `{}`, "pause: order/nightly"},
		{[]string{"schedule", "order", "nightly", "delete"}, "DELETE", "/schedules/order/nightly", "", "", "delete: order/nightly"},
		{[]string{"trigger", "order", "nightly"}, "POST", "/schedules/order/nightly/trigger", "", `{}`, "started r_9"},
		{[]string{"nodes"}, "GET", "/nodes", "", "", "order[1 2]"},
		{[]string{"versions"}, "GET", "/versions", "", "", "order"},
		{[]string{"version", "show", "order"}, "GET", "/flows/order/version", "", "", "version 2 (set), 10% on version 3"},
		{[]string{"health"}, "GET", "/health", "", "", "ok: true"},
	}
	for _, c := range cases {
		code, out, errw := runCLI(t, srv, nil, c.args...)
		if code != ExitOK {
			t.Errorf("%v: exit %d: %s", c.args, code, errw)
			continue
		}
		f.mu.Lock()
		var s seen
		for _, g := range f.got {
			if g.method == c.method && g.path == c.path {
				s = g
			}
		}
		f.got = nil
		f.mu.Unlock()
		if s.method == "" {
			t.Errorf("%v: no %s %s", c.args, c.method, c.path)
			continue
		}
		if s.query != c.qry {
			t.Errorf("%v: query %q, want %q", c.args, s.query, c.qry)
		}
		if c.method == "POST" && s.ctype != "application/json" {
			t.Errorf("%v: content type %q", c.args, s.ctype)
		}
		if c.body != "" {
			var want map[string]any
			if err := json.Unmarshal([]byte(c.body), &want); err != nil {
				t.Fatal(err)
			}
			gb, _ := json.Marshal(s.body)
			wb, _ := json.Marshal(want)
			if string(gb) != string(wb) {
				t.Errorf("%v: body %s, want %s", c.args, gb, wb)
			}
		}
		if !strings.Contains(out, c.out) {
			t.Errorf("%v: output lacks %q:\n%s", c.args, c.out, out)
		}
	}
	// Runs that cannot be read are counted under what the others show.
	_, bad := newFake(t, map[string]answer{
		"GET /runs":         {body: `{"runs":[{"id":"r_1","flow":"order"}],"damaged":2}`},
		"GET /queues":       {body: `{"queues":[{"name":"mail"}],"scanned":1,"damaged":2}`},
		"POST /runs/cancel": {body: `{"matched":1,"changed":1,"damaged":2}`},
	})
	for _, args := range [][]string{{"runs"}, {"queues"}, {"cancel", "--all", "--flow", "order"}} {
		if code, out, errw := runCLI(t, bad, nil, args...); code != ExitOK || !strings.Contains(out, "cannot be read: 2") {
			t.Errorf("%v: exit %d, %s%s; want the 2 runs that cannot be read", args, code, out, errw)
		}
	}
	// version ramp posts then shows.
	code, _, errw := runCLI(t, srv, nil, "version", "ramp", "order", "3", "10")
	if code != ExitOK {
		t.Fatalf("ramp: %d %s", code, errw)
	}
	f.mu.Lock()
	post := f.got[0]
	f.mu.Unlock()
	if post.method != "POST" || post.body["mode"] != "ramp" || post.body["version"] != float64(3) || post.body["pct"] != float64(10) {
		t.Fatalf("ramp sent %+v", post)
	}
}

// A refusal is exit 1 with the server's code and message; a bad command
// line is exit 2 and sends nothing.
func TestExitCodes(t *testing.T) {
	f, srv := newFake(t, map[string]answer{
		"POST /runs/r_1/move": {403, `{"error":{"code":"forbidden","message":"not allowed"}}`},
		"POST /runs/cancel":   {body: `{"matched":2,"changed":1,"failed":1}`},
		"GET /health":         {body: `{"ok":false}`},
	})
	code, _, errw := runCLI(t, srv, nil, "move", "r_1", "2")
	if code != ExitError || !strings.Contains(errw, "HTTP 403 forbidden: not allowed") {
		t.Fatalf("refusal: %d %s", code, errw)
	}
	if code, _, _ := runCLI(t, srv, nil, "cancel", "--all", "--flow", "order"); code != ExitError {
		t.Fatalf("a bulk change with failures: exit %d", code)
	}
	if code, out, _ := runCLI(t, srv, nil, "--json", "cancel", "--all", "--flow", "order"); code != ExitError || !strings.Contains(out, `"failed"`) {
		t.Fatalf("a bulk change with failures under --json: exit %d %s", code, out)
	}
	if code, _, _ := runCLI(t, srv, nil, "health"); code != ExitError {
		t.Fatalf("health not ok: exit %d", code)
	}
	f.got = nil
	for _, args := range [][]string{
		{},
		{"nope"},
		{"inspect"},
		{"cancel", "--all"},
		{"cancel", "r_1", "--flow", "order"},
		{"reset", "r_1", "--seen", "m1"},
		{"reset", "r_1", "--from", "~start"}, // nobody looked at its preview
		{"move", "r_1", "zero"},
		{"send", "r_1", "approve", "not json"},
		{"pause"},
		{"pause", "--queue", "a", "--flow", "b"},
		{"resume", "--flow", "order"},
		{"resume", "--flow", "order", "--status", "changed", "--dry-run"},
		{"unpause"},
		{"unpause", "r_1", "--queue", "a"},
		{"prune"},
		{"version", "ramp", "order", "3", "200"},
		{"version", "drop", "order"},
		{"schedule", "order", "nightly", "explode"},
		{"runs", "--label", "nokey"},
		{"--header", "no colon", "runs"},
	} {
		if code, _, _ := runCLI(t, srv, nil, args...); code != ExitUsage {
			t.Errorf("%q: exit %d, want %d", args, code, ExitUsage)
		}
	}
	if len(f.got) != 0 {
		t.Fatalf("a bad command line reached the server: %+v", f.got)
	}
	if code, _, errw := runCLI(t, nil, map[string]string{}, "runs"); code != ExitUsage || !strings.Contains(errw, EnvURL) {
		t.Fatalf("no URL: %d %s", code, errw)
	}
}

// Headers come from the environment and flags; a token is never printed.
func TestHeadersAndSecrets(t *testing.T) {
	f, srv := newFake(t, map[string]answer{"GET /changed": {body: `{"runs":[]}`}})
	env := map[string]string{EnvToken: "tok-secret", EnvHeader: "Cookie: s=1"}
	if code, _, errw := runCLI(t, srv, env, "changed"); code != ExitOK {
		t.Fatal(errw)
	}
	if s := f.last(t); s.auth != "Bearer tok-secret" || s.cookie != "s=1" {
		t.Fatalf("headers %+v", s)
	}
	_, out, _ := runCLI(t, srv, env, "help", "runs")
	_, out2, _ := runCLI(t, srv, env, "--help")
	if strings.Contains(out+out2, "tok-secret") {
		t.Fatal("help printed the token")
	}
	if !strings.Contains(out2, "changed") || !strings.Contains(out, "--flow") {
		t.Fatalf("help text:\n%s\n%s", out2, out)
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
