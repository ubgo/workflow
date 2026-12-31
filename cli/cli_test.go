package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// seen is one request the fake server got.
type seen struct {
	method, path, query, ctype, auth, cookie string
	body                                     map[string]any
}

// fakeAPI answers "METHOD path" with a canned status and body and records
// every request.
type fakeAPI struct {
	mu      sync.Mutex
	answers map[string]answer
	got     []seen
}

type answer struct {
	status int
	body   string
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	path := strings.TrimPrefix(r.URL.Path, "/admin")
	f.mu.Lock()
	f.got = append(f.got, seen{r.Method, path, r.URL.RawQuery, r.Header.Get("Content-Type"), r.Header.Get("Authorization"), r.Header.Get("Cookie"), m})
	a, ok := f.answers[r.Method+" "+path]
	f.mu.Unlock()
	if !ok {
		a = answer{404, `{"error":{"code":"not_found","message":"no such route"}}`}
	}
	if a.status == 0 {
		a.status = 200
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(a.status)
	_, _ = io.WriteString(w, a.body)
}

func (f *fakeAPI) last(t *testing.T) seen {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.got) == 0 {
		t.Fatal("no request reached the server")
	}
	return f.got[len(f.got)-1]
}

// runCLI runs the command against srv with env as the environment.
func runCLI(t *testing.T, srv *httptest.Server, env map[string]string, args ...string) (int, string, string) {
	t.Helper()
	var out, errw bytes.Buffer
	if env == nil {
		env = map[string]string{}
	}
	if _, ok := env[EnvURL]; !ok && srv != nil {
		env[EnvURL] = srv.URL + "/admin"
	}
	code := Run(context.Background(), args, Options{Stdout: &out, Stderr: &errw, Getenv: func(k string) string { return env[k] }})
	return code, out.String(), errw.String()
}

func newFake(t *testing.T, answers map[string]answer) (*fakeAPI, *httptest.Server) {
	f := &fakeAPI{answers: answers}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

const changedDetail = `{"id":"r_1","flow":"order","status":"changed","pin":1,"attempt":1,"records":1,
"error":{"message":"workflow: the code no longer matches this run's history: reserve#0 was saved as a run","code":"changed"},
"history":true,"calls":[{"key":"reserve#0","kind":"run","status":"done","attempt":1,"tries":1}],
"advice":{"summary":"The code no longer makes the calls this run made.","steps":[
{"title":"Deploy the old body again, then resume","detail":"keep version 1","supported":true},
{"op":"move","title":"Move the run","detail":"no other version is served","supported":false}]}}`

// A plain job that may have done its work says so beside its status.
func TestInspectTellsAJobsWork(t *testing.T) {
	for _, unknown := range []bool{true, false} {
		_, srv := newFake(t, map[string]answer{"GET /runs/r_1": {body: fmt.Sprintf(`{"id":"r_1","status":"failed","history":true,"job":true,"bodyUnknown":%v}`, unknown)}})
		code, out, errw := runCLI(t, srv, nil, "inspect", "r_1")
		if code != ExitOK || strings.Contains(out, "may have happened") != unknown {
			t.Fatalf("exit %d, unknown %v: %s%s", code, unknown, out, errw)
		}
	}
}

// A no that is not sure, and an effect that may have happened twice, are told
// from a plain no and a plain done.
func TestInspectTellsAnUnsureCall(t *testing.T) {
	_, srv := newFake(t, map[string]answer{"GET /runs/r_1": {body: `{"id":"r_1","status":"failed","history":true,"calls":[
{"key":"plain#0","kind":"do","status":"failed","tries":1},{"key":"unsure#0","kind":"do","status":"failed","tries":2,"unknown":true,"unsure":true},
{"key":"twice#0","kind":"do","status":"done","tries":2,"unsure":true},{"key":"again#0","kind":"do","status":"retry","tries":1,"unsure":true}]}`}})
	code, out, errw := runCLI(t, srv, nil, "inspect", "r_1")
	if code != ExitOK {
		t.Fatalf("exit %d: %s", code, errw)
	}
	for key, want := range map[string]string{"plain#0": "failed 1", "unsure#0": "failed (may have happened) 2", "twice#0": "done (may have happened twice) 2",
		"again#0": "retry (an earlier try may have acted) 1"} {
		found := false
		for _, l := range strings.Split(out, "\n") {
			f := strings.Join(strings.Fields(l), " ")
			found = found || strings.HasPrefix(f, key+" do "+want)
		}
		if !found {
			t.Errorf("no line %q %q:\n%s", key, want, out)
		}
	}
}

// inspect says which full limit a run waits for and who holds it.
func TestInspectTellsTheLimit(t *testing.T) {
	_, srv := newFake(t, map[string]answer{"GET /runs/r_1": {body: `{"id":"r_1","status":"queued","waitingFor":"a slot of limit seller:7","history":true,
"limit":{"key":"seller:7","max":2,"held":2,"hidden":1,"summary":"2 of 2 slots are held.","holders":[{"run":"r_2","flow":"parcel","status":"waiting","child":"part"}]}}`}})
	code, out, errw := runCLI(t, srv, nil, "inspect", "r_1")
	for _, want := range []string{"full limit seller:7: 2 of 2 slots are held.", "holders you may not see: 1", "r_2      parcel  waiting  part"} {
		if code != ExitOK || !strings.Contains(out, want) {
			t.Errorf("exit %d, output lacks %q:\n%s%s", code, want, out, errw)
		}
	}
}

// inspect names the call a cancel waits for.
func TestInspectTellsWhatACancelWaitsFor(t *testing.T) {
	_, srv := newFake(t, map[string]answer{"GET /runs/r_1": {body: `{"id":"r_1","status":"running","cancelAsked":true,"history":true,
"cancelWait":{"calls":["charge#0"],"running":1,"summary":"The run ends when charge#0 has returned."}}`}})
	code, out, errw := runCLI(t, srv, nil, "inspect", "r_1")
	if want := "\nasked to cancel: The run ends when charge#0 has returned.\n"; code != ExitOK || !strings.Contains(out, want) {
		t.Errorf("exit %d, output lacks %q:\n%s%s", code, want, out, errw)
	}
}

// inspect prints the changed run's error, what to do, and its calls.
func TestInspectChanged(t *testing.T) {
	f, srv := newFake(t, map[string]answer{"GET /runs/r_1": {body: changedDetail}})
	code, out, errw := runCLI(t, srv, map[string]string{EnvToken: "tok-123"}, "inspect", "r_1")
	if code != ExitOK {
		t.Fatalf("exit %d: %s", code, errw)
	}
	for _, want := range []string{"status       changed", "error (changed): workflow: the code no longer matches", "what to do: The code no longer makes",
		"1. Deploy the old body again", "2. Move the run (this backend cannot)", "reserve#0  run"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	if s := f.last(t); s.auth != "Bearer tok-123" || s.method != "GET" {
		t.Fatalf("request %+v", s)
	}
	// --json prints the server's answer as it came.
	code, out, _ = runCLI(t, srv, nil, "--json", "inspect", "r_1")
	if code != ExitOK || !strings.HasPrefix(out, `{"id":"r_1"`) {
		t.Fatalf("--json: %d %s", code, out)
	}
}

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
		"GET /runs/r_1/reset-plan":              {body: `{"from":"~start","attempt":2,"again":[{"key":"reserve#0","kind":"run","status":"done","noKey":true,"signal":"ok#0"}],"kept":[],"unknown":["ship#0"],"raises":["charge"]}`},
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
		{[]string{"reset", "r_1", "--from", "charge#0", "--keep-done", "--next-key", "charge#0"}, "POST", "/runs/r_1/reset", "", `{"from":"charge#0","keepDone":true,"dropSignals":false,"nextKey":["charge#0"]}`, "reset: r_1"},
		{[]string{"reset", "r_1", "--from", "~start", "--preview"}, "GET", "/runs/r_1/reset-plan", "from=~start", "", "unknown outcome (older attempts): ship#0"},
		{[]string{"reset", "r_1", "--from", "~start", "--preview"}, "GET", "/runs/r_1/reset-plan", "from=~start", "", "unknown outcome (older attempts): ship#0"},
		{[]string{"reset", "r_1", "--from", "~start", "--preview"}, "GET", "/runs/r_1/reset-plan", "from=~start", "", "decline count raised for: charge"},
		{[]string{"reset", "r_1", "--from", "~start", "--preview"}, "GET", "/runs/r_1/reset-plan", "from=~start", "", "takes signal ok#0"},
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
		{"reset", "r_1"},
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

// --all is every run the filter matches: the command goes on while the server
// says that more match, and prints the sum.
func TestBulkGoesOnUntilNothingIsLeft(t *testing.T) {
	var after []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			After string
			Limit int
		}
		_ = json.NewDecoder(r.Body).Decode(&b)
		after = append(after, fmt.Sprint(b.After, "/", b.Limit))
		n, next := 50, "c."+strconv.Itoa(len(after))
		if b.Limit > 0 {
			n = b.Limit
		}
		if len(after) == 3 {
			n, next = 7, ""
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"matched":%d,"changed":%d,"next":%q}`, n, n, next)
	}))
	defer srv.Close()
	for _, c := range []struct {
		args  []string
		asked []string
		says  string
	}{
		{nil, []string{"/0", "c.1/0", "c.2/0"}, "107 matched, 107 changed, 0 failed\n"},
		{[]string{"--json"}, []string{"/0", "c.1/0", "c.2/0"}, `"matched":107`},
		{[]string{"--limit", "20"}, []string{"/20"}, "20 matched, 20 changed, 0 failed\nmore runs may match: --limit 20 stopped here\n"},
	} {
		after = nil
		code, out, errw := runCLI(t, srv, nil, append([]string{"cancel", "--all", "--flow", "order"}, c.args...)...)
		if code != ExitOK || !strings.Contains(out, c.says) || !slices.Equal(after, c.asked) {
			t.Errorf("%v: exit %d, asked %v, said %q %s", c.args, code, after, out, errw)
		}
	}
}
