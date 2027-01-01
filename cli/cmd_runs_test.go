package cli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
)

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

// The server says beside an old list of what was not given back that some of it may be back. Each
// place that prints the error prints that too.
func TestWhatAnErrorDoesNotKnowIsPrinted(t *testing.T) {
	const e = `"error":{"message":"not given back: card#0","since":"some of it may be back"}`
	_, srv := newFake(t, map[string]answer{
		"GET /runs/r_1": {body: `{"id":"r_1","status":"failed","history":true,` + e + `,"calls":[{"key":"parcel#0","kind":"call","status":"failed","tries":1,` + e + `}]}`},
		"GET /runs":     {body: `{"runs":[{"id":"r_1","flow":"order","status":"failed",` + e + `}]}`},
	})
	for args, want := range map[string]int{"inspect r_1": 2, "runs": 1} {
		code, out, errw := runCLI(t, srv, nil, strings.Fields(args)...)
		if got := strings.Count(out, "not given back: card#0 (some of it may be back)"); code != ExitOK || got != want {
			t.Errorf("%s: exit %d, said %d times, want %d: %s%s", args, code, got, want, out, errw)
		}
	}
}

// A charge of an older attempt or of a child is in no line of the table, and may stand all the same.
func TestInspectSaysWhatItDoesNotShow(t *testing.T) {
	for name, c := range map[string]struct{ more, want string }{
		"older attempts and children": {`,"pastTotal":2,"childrenTotal":3`, "not shown: the calls of 2 older attempts or generations and 3 child runs. What they did may still stand"},
		"one child":                   {`,"childrenTotal":1`, "not shown: the calls of 1 child run. What they did may still stand"},
		"nothing more":                {"", ""},
	} {
		t.Run(name, func(t *testing.T) {
			_, srv := newFake(t, map[string]answer{"GET /runs/r_1": {body: `{"id":"r_1","status":"done","history":true,"calls":[
{"key":"pay#0","kind":"do","status":"done"},{"key":"transfer#0","kind":"do","status":"done","compensates":"pay#0"}]` + c.more + `}`}})
			code, out, errw := runCLI(t, srv, nil, "inspect", "r_1")
			if code != ExitOK {
				t.Fatalf("exit %d: %s", code, errw)
			}
			if c.want == "" && strings.Contains(out, "not shown") || !strings.Contains(out, c.want) {
				t.Errorf("want %q in\n%s", c.want, out)
			}
			if !strings.Contains(out, "do, to give back pay#0") {
				t.Errorf("no word of what transfer#0 gives back:\n%s", out)
			}
		})
	}
}
