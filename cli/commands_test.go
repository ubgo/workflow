package cli

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// serverAnswers is what the server of testdata/commands.txt says. A path that
// is not here is a 404.
var serverAnswers = map[string]string{
	"GET /features": `{"abilities":[{"name":"nodes","has":true}],"operations":[{"operation":"nodes","supported":true},{"operation":"prune","supported":false,"missing":"the backend keeps every run"}],"payloads":true}`,
	"GET /runs": `{"runs":[{"id":"r_1","flow":"order","status":"changed","pin":1,"version":2,"attempt":3,"node":"a","records":4,"dueAt":"2026-12-01T09:00:00Z","error":{"message":"boom","code":"x","try":2}},
{"id":"r_2","flow":"mail","status":"done"}],"next":"c.1"}`,
	"GET /failures": `{"runs":[]}`,
	"GET /changed":  `{"runs":[{"id":"r_1","flow":"order","status":"changed","pin":1}]}`,
	"GET /runs/r_1": `{"id":"r_1","flow":"order","key":"o-7","status":"waiting","pin":1,"attempt":2,"queue":"mail","labels":{"team":"shop","area":"north"},"waitingFor":"a slot","parent":"r_0","changedBy":"ops",
"created":"2026-12-01T09:00:00Z","ended":"2026-12-01T10:00:00+01:00","error":{"message":"no code"},"bodyUnknown":true,"history":true,"untaken":["go"],"attempts":[{"n":1,"from":"~start","status":"failed"}],"children":[{"run":"r_3","record":"part#0"}],
"calls":[{"key":"charge#0","kind":"do","action":"card","status":"failed","tries":2,"unknown":true,"error":{"message":"card refused"},"ended":"2026-12-01T09:00:01Z"},{"key":"nap#0","kind":"sleep","status":"waiting","wakeAt":"2026-12-02T09:00:00Z"}],
"callsTotal":9,"callsFrom":2,"callsNext":4,
"advice":{"summary":"Look at the card.","steps":[{"op":"resume","title":"Resume it","detail":"when the card works","supported":true},{"op":"move","title":"Move it","detail":"to version 2","supported":false}]},
"limit":{"key":"seller:7","hidden":1,"summary":"2 of 2 slots are held.","holders":[{"run":"r_5","flow":"parcel","status":"running"},{"run":"r_6","flow":"parcel","status":"waiting","child":"part"}]},
"cancelWait":{"summary":"The run ends when charge#0 has returned."}}`,
	"GET /runs/r_2": `{"id":"r_2","flow":"mail","status":"done","history":false}`,
	"GET /runs/r_3": `{"id":"r_3","flow":"mail","status":"queued","history":true,"limit":{"key":"seller:7","summary":"2 of 2 slots are held."}}`,
	"GET /runs/r_7": `{"id":"r_7","flow":"parcel","status":"waiting","pin":1,"attempt":2,"waitingFor":"signal packed, signal lost","history":true,
"waits":[{"key":"desk#0","signal":"packed","answerId":"~answer/i_1/2/desk#0"},{"key":"desk#0","signal":"lost","until":"2026-12-02T09:00:00Z","answerId":"~answer/i_1/2/desk#0"}],
"calls":[{"key":"desk#0","kind":"select","action":"packed | lost","status":"waiting"}]}`,
	"POST /runs/r_7/send": `{"ok":true,"run":{"id":"r_7","status":"queued"}}`,
	"GET /runs/r_1/reset-plan": `{"run":{"attempt":2,"generation":5},"mark":"m1","from":"charge#0","attempt":3,
"again":[{"key":"charge#0","kind":"do","status":"failed","newKey":"charge#0/2","raisesKey":true,"dependsOn":["a#0","b#0"],"equalTo":["c#0"],"signal":"go#0","unknown":true,"noKey":true},{"key":"mail#0","kind":"do","status":"done"}],
"kept":["a#0","b#0"],"notes":["child pay#0 may still act","the child stays"],"stillRunning":1,"unknown":["ship#0"],"raises":["charge"],"effects":[{"name":"pay#0","state":"given back","by":"refund#0"}],"effectsHidden":3}`,
	"GET /runs/r_1/reset-points":            `{"points":[{"from":"parts#0","keepDone":true,"child":"r_3","why":"child r_3 of parts#0 failed"},{"from":"charge#0","isGuess":true,"why":"charge#0 is the last call that failed"}]}`,
	"GET /runs/r_2/reset-points":            `{"points":[]}`,
	"GET /runs/r_2/reset-plan":              `{"mark":"m2","from":"~start","attempt":2,"stillRunning":1,"notesHidden":2}`,
	"POST /runs/r_1/cancel":                 `{"ok":true,"run":{"id":"r_1","status":"cancelled"}}`,
	"POST /runs/r_1/resume":                 `{"ok":true}`,
	"POST /runs/r_1/reset":                  `{"ok":true,"run":{"id":"r_1","status":"queued"}}`,
	"POST /runs/r_1/move":                   `{"ok":true,"run":{"id":"r_1","status":"queued"}}`,
	"POST /runs/r_1/send":                   `{"ok":true,"run":{"id":"r_1","status":"waiting"}}`,
	"POST /runs/cancel":                     `{"matched":2,"changed":1,"failed":1,"next":"c.1"}`,
	"POST /runs/resume":                     `{"matched":3,"changed":0,"dryRun":true}`,
	"POST /runs/prune":                      `{"pruned":4}`,
	"POST /pause":                           `{"ok":true}`,
	"POST /resume":                          `{"ok":true}`,
	"GET /pauses":                           `{"paused":[{"queue":"mail"},{"flow":"order"},{"default":true}]}`,
	"GET /queues":                           `{"queues":[{"name":"mail","queued":1,"delayed":2,"running":3,"waiting":4,"failed":5,"changed":6,"oldestDue":"2026-12-01T09:00:00Z","paused":true},{"name":"","queued":7}],"scanned":1000,"truncated":true}`,
	"GET /schedules":                        `{"schedules":[{"flow":"order","name":"nightly","expr":"0 3 * * *","zone":"Europe/Paris","misfire":"skip","revision":2,"next":"2026-12-02T02:00:00Z","paused":true,"lastTick":"2026-12-01T02:00:00Z","lastRun":"r_9"},{"flow":"mail","name":"hourly","expr":"0 * * * *"}]}`,
	"GET /schedules/order/nightly":          `{"flow":"order","name":"nightly","expr":"0 3 * * *"}`,
	"POST /schedules/order/nightly/pause":   `{"ok":true}`,
	"POST /schedules/order/nightly/resume":  `{"ok":true}`,
	"DELETE /schedules/order/nightly":       `{"ok":true}`,
	"POST /schedules/order/nightly/trigger": `{"ok":true,"run":"r_9"}`,
	"GET /nodes":                            `{"nodes":[{"node":"a","flows":{"order":[1,2],"mail":[3]},"seen":"2026-12-01T09:00:00Z"},{"node":"b"}]}`,
	"GET /versions":                         `{"versions":[{"flow":"order","pin":1,"runs":2,"served":true,"oldestDue":"2026-12-01T09:00:00Z"},{"flow":"mail","pin":3,"runs":1}]}`,
	"POST /flows/order/version":             `{"ok":true}`,
	"GET /flows/order/version": `{"flow":"order","mode":"ramp","current":2,"ramp":3,"rampPct":10,"nodes":[{"node":"a"}],
"log":[{"at":"2026-12-01T09:00:00Z","by":"ops","current":2,"ramp":3,"rampPct":10},{"at":"2026-11-01T09:00:00Z","current":2}]}`,
	"GET /flows/mail/version":  `{"flow":"mail","mode":"follow","current":1}`,
	"POST /flows/late/version": `{"ok":true}`,
	"GET /health":              `{"ok":false,"at":"2026-12-01T09:00:00Z","stranded":[{"flow":"order","pin":1,"runs":2}]}`,
	"GET /well/health":         `{"ok":true,"at":"2026-12-01T09:00:00Z"}`,
}

// TestCommands runs every command line of testdata/commands.txt. Under each
// stands all that a script or a person can see of it: the requests, in order,
// the exit code, and each line of stdout ("1|") and stderr ("2|").
func TestCommands(t *testing.T) {
	text, err := os.ReadFile("testdata/commands.txt")
	if err != nil {
		t.Fatal(err)
	}
	tried := map[string]bool{}
	for _, block := range strings.Split(string(text), "\n$ ")[1:] {
		line, want, _ := strings.Cut(block, "\n")
		want, _, _ = strings.Cut(want, "\n#") // the title of the next part
		args := strings.Fields(line)[1:]
		for _, a := range args {
			tried[a] = true
		}
		if got := transcript(t, args); got != strings.TrimSpace(want) {
			t.Errorf("%s\ngot  %q\nwant %q", line, got, strings.TrimSpace(want))
		}
	}
	for _, c := range commands() {
		if !tried[c.name] {
			t.Errorf("no line of testdata/commands.txt runs %s", c.name)
		}
	}
}

// transcript runs one command line and writes down what it did.
func transcript(t *testing.T, args []string) string {
	t.Helper()
	var did strings.Builder
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		path := strings.TrimPrefix(r.URL.RequestURI(), "/admin")
		fmt.Fprintln(&did, strings.TrimSpace(fmt.Sprintf("> %s %s %s", r.Method, path, body)))
		w.Header().Set("Content-Type", "application/json")
		answer, ok := serverAnswers[r.Method+" "+strings.TrimPrefix(r.URL.Path, "/admin")]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			answer = `{"error":{"code":"not_found","message":"no such thing"}}`
		}
		_, _ = io.WriteString(w, answer)
	}))
	defer srv.Close()
	env := map[string]string{EnvURL: srv.URL + "/admin"}
	for i, a := range args {
		if a == "WELL" { // the server of a backend that is well
			args, env[EnvURL] = args[i+1:], srv.URL+"/admin/well"
			break
		}
	}
	var out, errw bytes.Buffer
	code := Run(context.Background(), args, Options{Stdout: &out, Stderr: &errw, Getenv: func(k string) string { return env[k] }})
	fmt.Fprintf(&did, "exit %d\n", code)
	for _, stream := range []struct{ mark, text string }{{"1|", out.String()}, {"2|", errw.String()}} {
		for _, l := range strings.SplitAfter(strings.ReplaceAll(stream.text, srv.URL, "http://server"), "\n") {
			if l != "" {
				did.WriteString(stream.mark + l)
			}
		}
	}
	return strings.TrimSpace(did.String())
}
