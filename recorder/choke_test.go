package recorder_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
)

// never marks a secret no path may hand to the Redactor or keep: nothing
// scrubs it, so it shows wherever it leaks.
const never recorder.PayloadKind = ""

// vault makes unique secrets and scrubs each one only when it is asked about
// under the PayloadKind it belongs to, as plain text, the way an app's
// Redactor would find it.
type vault struct {
	mu       sync.Mutex
	kinds    map[string]recorder.PayloadKind
	scrubbed map[string]bool
}

func newVault() *vault {
	return &vault{kinds: map[string]recorder.PayloadKind{}, scrubbed: map[string]bool{}}
}

func (v *vault) secret(kind recorder.PayloadKind) string {
	v.mu.Lock()
	defer v.mu.Unlock()
	s := fmt.Sprintf("secret-%04d-value", len(v.kinds))
	v.kinds[s] = kind
	return s
}

func (v *vault) json(kind recorder.PayloadKind) []byte {
	b, _ := json.Marshal(map[string]string{"v": v.secret(kind)})
	return b
}

func (v *vault) Redact(info recorder.PayloadInfo, body []byte) []byte {
	v.mu.Lock()
	defer v.mu.Unlock()
	s := string(body)
	for sec, kind := range v.kinds {
		if kind == info.Kind && strings.Contains(s, sec) {
			s = strings.ReplaceAll(s, sec, "***")
			v.scrubbed[sec] = true
		}
	}
	return []byte(s)
}

// leaks names the secrets found in text, plain or in base64 at any alignment.
func (v *vault) leaks(text string) []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	var out []string
	for sec, kind := range v.kinds {
		forms := []string{sec}
		for pad := range 3 {
			enc := base64.RawStdEncoding.EncodeToString([]byte(strings.Repeat("x", pad) + sec))
			forms = append(forms, enc[(pad*8+5)/6:(pad+len(sec))*8/6]) // the digits only the secret decides
		}
		for _, f := range forms {
			if strings.Contains(text, f) {
				out = append(out, fmt.Sprintf("%s (%q)", sec, kind))
				break
			}
		}
	}
	return out
}

// text is every string and byte slice a value holds.
func text(v reflect.Value) string {
	var b strings.Builder
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Pointer, reflect.Interface:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Struct:
			for i := range v.NumField() {
				walk(v.Field(i))
			}
		case reflect.Slice, reflect.Array:
			if v.Type().Elem().Kind() == reflect.Uint8 {
				b.Write(v.Bytes())
				b.WriteByte('\n')
				return
			}
			for i := range v.Len() {
				walk(v.Index(i))
			}
		case reflect.Map:
			for _, k := range v.MapKeys() {
				walk(k)
				walk(v.MapIndex(k))
			}
		case reflect.String:
			b.WriteString(v.String())
			b.WriteByte('\n')
		}
	}
	walk(v)
	return b.String()
}

// fillBytes puts a secret in every payload field of a struct that is still
// empty, so a field a later version adds is covered too.
func (v *vault) fillBytes(ptr any) {
	s := reflect.ValueOf(ptr).Elem()
	for i := range s.NumField() {
		f := s.Field(i)
		if f.Type() == reflect.TypeFor[[]byte]() && f.Len() == 0 {
			f.SetBytes(v.json(never))
		}
	}
}

// savedErr is an error whose message is kept and whose other parts are not.
func (v *vault) savedErr(kind recorder.PayloadKind) *journal.SavedError {
	end := v.childEnd(workflow.StatusFailed)
	return &journal.SavedError{Msg: "boom " + v.secret(kind), Code: "permanent", Type: v.json(never), End: &end}
}

func (v *vault) childEnd(st workflow.RunStatus) journal.ChildEnd {
	e := journal.ChildEnd{Ref: journal.ChildRef{Flow: "child", ID: "r_child"}, Status: st, Labels: map[string]string{"l": v.secret(never)}}
	if st == workflow.StatusDone {
		e.Out = v.json(never)
	} else {
		e.Err, e.Type = "boom "+v.secret(never), v.json(never)
	}
	return e
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

var spawnAt = journal.Address{Instance: "i1", Attempt: 1, Key: "kids#0"}

// librarySignals is every signal the library sends itself, with children that
// ended done and failed.
func (v *vault) librarySignals() map[string][]byte {
	done, failed := v.childEnd(workflow.StatusDone), v.childEnd(workflow.StatusFailed)
	return map[string][]byte{
		spawnAt.EndSignal():         mustJSON(done),
		spawnAt.EndSignal() + "f":   mustJSON(failed),
		spawnAt.EndedSignal():       mustJSON(v.childEnd(workflow.StatusDone)),
		spawnAt.EndedSignal() + "f": mustJSON(failed),
		spawnAt.GroupSignal():       mustJSON(journal.GroupOf([]journal.ChildEnd{done, failed}, false)),
	}
}

// ownOutput is a record whose output is its own.
func ownOutput(v *vault, k journal.Kind) []journal.Record {
	return []journal.Record{{Key: "own#0", ID: "own", Output: v.json(recorder.PayloadCall)}}
}

// taker is a wait or a select: it holds the payload of the signal it took.
func taker(v *vault, k journal.Kind) []journal.Record {
	out := []journal.Record{{Key: "user#0", ID: "user", Took: journal.SignalKey("approve", 0), Output: v.json(recorder.PayloadCall)}}
	for name, body := range v.librarySignals() {
		out = append(out, journal.Record{Key: fmt.Sprintf("lib%d#0", len(out)), ID: "lib", Took: journal.SignalKey(name, 0), Output: body})
	}
	return out
}

// matrixRows is the records of each kind the journal has, with a secret in
// every payload. A kind with no row fails the test.
var matrixRows = map[journal.Kind]func(v *vault, k journal.Kind) []journal.Record{
	journal.KindDo:    ownOutput,
	journal.KindRun:   ownOutput,
	journal.KindSpawn: ownOutput,
	journal.KindSleep: ownOutput,
	journal.KindBody:  ownOutput,
	journal.KindCall: func(v *vault, k journal.Kind) []journal.Record {
		// it took its child's end, and saved the output it opened
		return []journal.Record{{Key: "own#0", ID: "own", Took: journal.SignalKey(spawnAt.EndSignal(), 0), Output: v.json(recorder.PayloadCall)}}
	},
	journal.KindWait:   taker,
	journal.KindSelect: taker,
	journal.KindSignal: func(v *vault, k journal.Kind) []journal.Record {
		out := []journal.Record{{Key: journal.SignalKey("approve", 0), ID: "approve", Output: v.json(recorder.PayloadCall)}}
		for name, body := range v.librarySignals() {
			out = append(out, journal.Record{Key: journal.SignalKey(name, 0), ID: name, Output: body})
		}
		return out
	},
	journal.KindEvent: func(v *vault, k journal.Kind) []journal.Record {
		return []journal.Record{
			{Key: "note#0", ID: "note", Output: mustJSON(journal.EventLine{Msg: "hi " + v.secret(recorder.PayloadEvent), Attrs: map[string]any{"token": v.secret(recorder.PayloadEvent)}})},
			// a line of the library's quotes a child's error
			{Key: "~page#0", Output: mustJSON(journal.EventLine{Msg: "child r_child stopped as changed: " + v.secret(recorder.PayloadError)})},
		}
	},
}

// journalKinds reads the kinds from the journal package's source.
func journalKinds(t *testing.T) []journal.Kind {
	t.Helper()
	files, err := filepath.Glob("../journal/*.go")
	if err != nil {
		t.Fatal(err)
	}
	var out []journal.Kind
	for _, name := range files {
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok || g.Tok != token.CONST {
				continue
			}
			for _, s := range g.Specs {
				vs := s.(*ast.ValueSpec)
				if id, ok := vs.Type.(*ast.Ident); !ok || id.Name != "Kind" {
					continue
				}
				for _, val := range vs.Values {
					k, err := strconv.Unquote(val.(*ast.BasicLit).Value)
					if err != nil {
						t.Fatal(err)
					}
					out = append(out, journal.Kind(k))
				}
			}
		}
	}
	if len(out) < 10 {
		t.Fatalf("found only the kinds %v", out)
	}
	return out
}

// captured is a store that keeps every write as it was handed over.
type captured struct {
	*recorder.MemoryStore
	mu    sync.Mutex
	runs  []recorder.Run
	calls []recorder.Call
}

func (c *captured) PutRun(ctx context.Context, w recorder.RunWrite) error {
	c.mu.Lock()
	c.runs = append(c.runs, w.Clone())
	c.mu.Unlock()
	return c.MemoryStore.PutRun(ctx, w)
}

func (c *captured) PutCalls(ctx context.Context, run workflow.RunID, calls []recorder.Call) error {
	c.mu.Lock()
	for _, w := range calls {
		c.calls = append(c.calls, w.Clone())
	}
	c.mu.Unlock()
	return c.MemoryStore.PutCalls(ctx, run, calls)
}

// viewSource is an engine with one run, its row and its whole view.
type viewSource struct {
	row  backend.RunRow
	view journal.View
}

func (s *viewSource) Query(context.Context, backend.RunQuery) (backend.RunPage, error) {
	return backend.RunPage{Runs: []backend.RunRow{s.row}}, nil
}

func (s *viewSource) View(context.Context, workflow.RunID) (journal.View, error) { return s.view, nil }

// matrixPaths is every way a payload or an error text reaches the store. Each
// returns how many of the records it handed over.
var matrixPaths = []struct {
	name string
	send func(t *testing.T, v *vault, rec *recorder.Recorder, recs []journal.Record) int
}{
	{"observer", func(t *testing.T, v *vault, rec *recorder.Recorder, recs []journal.Record) int {
		obs := rec.Observer()
		for _, r := range recs {
			obs(workflow.Observed{Run: "r1", Flow: "f", Instance: "i1", Record: r})
		}
		obs(workflow.Observed{Run: "r1", Flow: "f", Instance: "i1", Status: workflow.StatusFailed, Err: errors.New("boom " + v.secret(recorder.PayloadError)), Code: "permanent"})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := rec.Run(ctx); err != nil { // writes what is buffered
			t.Fatal(err)
		}
		return len(recs)
	}},
	{"live-row", func(t *testing.T, v *vault, rec *recorder.Recorder, _ []journal.Record) int {
		row := backend.RunRow{ID: "r1", Flow: "f", Instance: "i1", Status: workflow.StatusQueued, Err: v.savedErr(recorder.PayloadError)}
		v.fillBytes(&row)
		pass(t, rec, &viewSource{row: row})
		return 0
	}},
	{"copy-records", func(t *testing.T, v *vault, rec *recorder.Recorder, recs []journal.Record) int {
		fullCopy(t, v, rec, func(w *journal.View) { w.Records = recs })
		return len(recs)
	}},
	{"copy-past", func(t *testing.T, v *vault, rec *recorder.Recorder, recs []journal.Record) int {
		fullCopy(t, v, rec, func(w *journal.View) {
			w.Past = []journal.Stretch{{Instance: "i0", Generation: 1, Attempt: 1, Records: recs}}
		})
		return len(recs)
	}},
	{"copy-page", func(t *testing.T, v *vault, rec *recorder.Recorder, recs []journal.Record) int {
		fullCopy(t, v, rec, func(w *journal.View) { w.Page = recs })
		return len(recs)
	}},
}

func pass(t *testing.T, rec *recorder.Recorder, src recorder.Source) {
	t.Helper()
	rc, err := rec.Reconciler(src)
	if err != nil {
		t.Fatal(err)
	}
	if rep, err := rc.Once(context.Background()); err != nil || rep.Copied+rep.Updated != 1 {
		t.Fatalf("pass %+v %v", rep, err)
	}
}

// fullCopy copies a stopped run whose row and view hold a secret in every
// payload.
func fullCopy(t *testing.T, v *vault, rec *recorder.Recorder, set func(*journal.View)) {
	t.Helper()
	row := backend.RunRow{ID: "r1", Flow: "f", Instance: "i1", Status: workflow.StatusFailed, Err: v.savedErr(recorder.PayloadError)}
	v.fillBytes(&row)
	view := journal.View{Run: "r1", Flow: "f", Instance: "i1", Status: workflow.StatusFailed, Err: v.savedErr(recorder.PayloadError),
		StartInput: v.json(recorder.PayloadInput), Output: v.json(recorder.PayloadOutput), BodyErrs: []journal.SavedError{*v.savedErr(never)},
		Inputs: map[string][]byte{"own#0": v.json(never)}}
	set(&view)
	v.fillBytes(&view)
	pass(t, rec, &viewSource{row: row, view: view})
}

// Every record kind, on every path, with a unique secret in every payload:
// none is in what the store receives, plain or in base64, once the Redactor
// scrubs each under its own PayloadKind; and with the defaults no body is
// kept at all.
func TestEveryPayloadPassesTheRedactor(t *testing.T) {
	for _, kind := range journalKinds(t) {
		row := matrixRows[kind]
		if row == nil {
			t.Errorf("the journal kind %q has no row in matrixRows", kind)
			continue
		}
		for _, p := range matrixPaths {
			for _, keep := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/keep=%v", kind, p.name, keep), func(t *testing.T) {
					v := newVault()
					recs := row(v, kind)
					for i := range recs {
						r := &recs[i]
						r.Kind, r.Status, r.Attempt, r.Seq = kind, journal.StatusDone, 1, int64(i+1)
						r.Err, r.TryErrs = v.savedErr(recorder.PayloadError), []journal.SavedError{*v.savedErr(never)}
						v.fillBytes(r)
					}
					opts := []recorder.Option{recorder.WithClock(clock.NewFake(t0))}
					if keep {
						opts = append(opts, recorder.WithRedactor(v), recorder.WithOutputs(1<<20), recorder.WithInputs(1<<20), recorder.WithEvents(1<<20))
					}
					st := &captured{MemoryStore: recorder.NewMemoryStore()}
					rec, err := recorder.New(st, opts...)
					if err != nil {
						t.Fatal(err)
					}
					want := p.send(t, v, rec, recs)
					if len(st.calls) != want || len(st.runs) == 0 {
						t.Fatalf("the store got %d calls and %d runs, want %d calls", len(st.calls), len(st.runs), want)
					}
					if !keep {
						for _, r := range st.runs {
							if r.Input != nil || r.Output != nil {
								t.Errorf("a body kept by default: input %q output %q", r.Input, r.Output)
							}
						}
						for _, c := range st.calls {
							if c.Output != nil || c.OutputSize == 0 {
								t.Errorf("call %s: by default output %q size %d", c.Key, c.Output, c.OutputSize)
							}
						}
						return
					}
					if l := v.leaks(text(reflect.ValueOf(st.runs)) + text(reflect.ValueOf(st.calls))); len(l) > 0 {
						t.Errorf("secrets reached the store: %v", l)
					}
					if want == 0 {
						return
					}
					// what is kept was scrubbed, not dropped
					for _, r := range recs {
						var secs []string
						for sec, k := range v.kinds {
							if k != never && (strings.Contains(string(r.Output), sec) || strings.Contains(r.Err.Msg, sec)) {
								secs = append(secs, sec)
							}
						}
						if len(secs) == 0 {
							t.Errorf("record %s holds no secret to scrub", r.Key)
						}
						for _, sec := range secs {
							if !v.scrubbed[sec] {
								t.Errorf("record %s: the Redactor was never shown %s", r.Key, sec)
							}
						}
					}
				})
			}
		}
	}
}

// The scan itself finds a secret inside nested base64-coded JSON.
func TestLeaksFindsBase64(t *testing.T) {
	v := newVault()
	for range 3 { // the secrets land at different alignments
		e := v.childEnd(workflow.StatusDone)
		e.Labels = nil
		e.Out = append([]byte(strings.Repeat(" ", len(v.kinds)%3)), e.Out...)
		if l := v.leaks(string(mustJSON(e))); len(l) != 1 {
			t.Fatalf("found %v in %s", l, mustJSON(e))
		}
	}
}

// kid ends done or failed by its input, with a secret either way.
var kid = workflow.Define("kid", func(ctx workflow.Ctx, in order) (receipt, error) {
	if in.ID == "bad" {
		return receipt{}, workflow.Permanent(errors.New("declined " + in.Secret))
	}
	return receipt{Total: 1, Secret: in.Secret}, nil
})

var family = workflow.Define("family", func(ctx workflow.Ctx, in order) (int, error) {
	if _, err := workflow.Call(ctx, "one", kid, order{ID: "ok", Secret: in.Secret + "1"}); err != nil {
		return 0, err
	}
	_, _ = workflow.Call(ctx, "two", kid, order{ID: "bad", Secret: in.Secret + "2"})
	g, err := workflow.Spawn(ctx, "kids", kid, []order{{ID: "ok", Secret: in.Secret + "3"}, {ID: "bad", Secret: in.Secret + "4"}}, workflow.ReportEach())
	if err != nil {
		return 0, err
	}
	if _, err := workflow.Wait(ctx, "each", g.Ended()); err != nil {
		return 0, err
	}
	res, err := workflow.Wait(ctx, "all", g.Done())
	return res.Succeeded, err
})

// On the real engine: a parent that calls and spawns children keeps none of
// their secrets, on the ends' own records or on the waits that took them,
// with the observer alone and after a copy.
func TestChildEndsAreNotKept(t *testing.T) {
	const secret = "pw-9431-pw"
	red := recorder.RedactFunc(func(_ recorder.PayloadInfo, b []byte) []byte {
		return []byte(strings.ReplaceAll(string(b), secret, "***"))
	})
	r := newRig(t, rigOpts{observe: true, rec: []recorder.Option{recorder.WithOutputs(1 << 20), recorder.WithEvents(1 << 20), recorder.WithRedactor(red)}}, family, kid)
	h, err := family.Start(r.ctx, r.eng, order{ID: "p", Secret: secret})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	r.settle()
	v := newVault()
	v.kinds[secret] = never
	check := func(when string, ends int) {
		t.Helper()
		run := r.run(h.Ref().ID)
		if l := v.leaks(text(reflect.ValueOf(run))); len(l) > 0 {
			t.Fatalf("%s: a child's secret is in the parent's history: %+v", when, run)
		}
		n := 0
		for _, c := range run.Calls {
			if c.Kind == journal.KindSignal || c.Kind == journal.KindWait {
				n++
				if c.Output != nil || c.OutputSize == 0 {
					t.Fatalf("%s: %s kept %q, size %d", when, c.Key, c.Output, c.OutputSize)
				}
			}
		}
		if n != ends {
			t.Fatalf("%s: %d ends and waits, want %d: %+v", when, n, ends, run.Calls)
		}
	}
	check("observed", 2) // the two waits
	r.c.Advance(time.Second)
	if rep := r.once(r.reconciler()); rep.Copied == 0 {
		t.Fatalf("report %+v", rep)
	}
	check("copied", 2+5) // and two Calls' ends, two Ended, one Done
}
