package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/journal"
)

func TestRetryPolicy(t *testing.T) {
	now := time.Unix(1000, 0)
	boom := errors.New("boom")
	exp := RetryPolicy{Attempts: 100, Initial: time.Second, Max: 10 * time.Second}
	for tries, want := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 4: 8 * time.Second, 5: 10 * time.Second, 99: 10 * time.Second} {
		if at, ok := exp.nextTry(tries, now, now, boom); !ok || at.Sub(now) != want {
			t.Errorf("after try %d: %v %v, want %v", tries, at.Sub(now), ok, want)
		}
	}
	if d := (RetryPolicy{Initial: time.Hour}).delay(200, boom); d <= 0 {
		t.Errorf("an unbounded backoff overflowed to %v", d)
	}
	for name, c := range map[string]struct {
		p     RetryPolicy
		tries int
		err   error
		want  bool
	}{
		"no policy":               {RetryPolicy{}, 1, boom, false},
		"one attempt":             {RetryPolicy{Attempts: 1}, 1, boom, false},
		"used up":                 {RetryPolicy{Attempts: 3}, 3, boom, false},
		"due at once":             {RetryPolicy{Attempts: 3}, 2, boom, true},
		"permanent":               {RetryPolicy{Attempts: 3}, 1, Permanent(boom), false},
		"does not encode":         {RetryPolicy{Attempts: 3}, 1, unsavedError{boom}, false},
		"not sealed":              {RetryPolicy{Attempts: 3}, 1, unsealedError("no key"), true},
		"until, in time":          {RetryPolicy{Until: time.Minute, Initial: 59 * time.Second}, 1, boom, true},
		"until, too late":         {RetryPolicy{Until: time.Minute, Initial: time.Minute}, 1, boom, false},
		"retry after, past until": {RetryPolicy{Until: time.Minute}, 1, RetryAfter(time.Hour, boom), false},
	} {
		if _, ok := c.p.nextTry(c.tries, now, now, c.err); ok != c.want {
			t.Errorf("%s: another try %v, want %v", name, ok, c.want)
		}
	}
	own := RetryPolicy{
		Attempts: 9,
		Initial:  time.Hour,
		DelayFor: func(err error) (time.Duration, bool) { return time.Minute, errors.Is(err, boom) },
	}
	if own.delay(1, boom) != time.Minute || own.delay(1, errors.New("other")) != time.Hour || own.delay(1, RetryAfter(time.Second, boom)) != time.Second {
		t.Error("DelayFor and RetryAfter")
	}
	lo, hi := time.Hour, time.Duration(0)
	for range 1000 {
		d := RetryPolicy{Initial: 10 * time.Second, Jitter: 0.2}.delay(1, boom)
		lo, hi = min(lo, d), max(hi, d)
	}
	if lo < 8*time.Second || hi > 12*time.Second || hi-lo < time.Second {
		t.Errorf("jitter of 20%% gave %v to %v", lo, hi)
	}
}

func TestDecodeRule(t *testing.T) {
	type inner struct {
		Region string `json:"region" workflow:"required"`
	}
	type base struct {
		Amount int `workflow:"required"`
	}
	type in struct {
		base
		Name  string
		N     uint8
		One   *inner           `json:"one"`
		List  []inner          `json:"list"`
		ByKey map[string]inner `json:"byKey"`
		At    time.Time
	}
	for js, want := range map[string]string{
		`{"Amount":1}`:                                       "",
		`{"amount":1}`:                                       "", // any case, as encoding/json reads it
		`{"Amount":1,"Unknown":true,"one":null}`:             "",
		`{"Amount":1,"one":{"region":""}}`:                   "", // there, though empty
		`{"Name":"x"}`:                                       "required field Amount is missing",
		`{"Amount":1,"one":{}}`:                              "required field one.region is missing",
		`{"Amount":1,"list":[{"region":"a"},{"Region2":1}]}`: "required field list[1].region is missing",
		`{"Amount":1,"byKey":{"k":{}}}`:                      "required field byKey[k].region is missing",
		`{"Amount":null}`:                                    "required field Amount is missing", // null reads as zero, so it counts as missing
		`null`:                                               "required field Amount is missing", // as good as {}: the value is no pointer
		`{"Amount":1,"one":{"region":null}}`:                 "required field one.region is missing",
		`{"Amount":1,"N":300}`:                               "cannot unmarshal number 300",
		`{"Amount":"1"}`:                                     "cannot unmarshal string",
	} {
		var v in
		err := decodeSaved([]byte(js), &v)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%s: %v, want %q", js, err, want)
		}
	}
	var plain struct{ A, B int }
	if err := decodeSaved([]byte(`{"A":1,"C":2}`), &plain); err != nil || plain.A != 1 {
		t.Error("a type with no tag refuses nothing", err)
	}
}

// A mistake in more than one place is told in the same words each time: two stops of one
// run are one problem, and an alert groups by the text.
func TestTheSameMistakeHasTheSameText(t *testing.T) {
	type item struct {
		Shop  string `workflow:"required"`
		Price int    `workflow:"required"`
	}
	for name, c := range map[string]struct {
		fails func() error
		want  string
	}{
		"required fields in two entries of a map": {func() error {
			var v map[string]item
			return decodeSaved([]byte(`{"b":{"Shop":"s"},"a":{"Price":1},"c":{}}`), &v)
		}, "[a].Shop"},
		"two versions that are not older": {func() error {
			return Define("f", func(Ctx, int) (int, error) { return 0, nil }, Version(2), UpgradeFrom(3), ContinueFrom(4)).Err()
		}, "UpgradeFrom(3)"},
	} {
		for range 50 { // a map is walked in another order each time
			if err := c.fails(); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s: %v, want it to name %s", name, err, c.want)
				break
			}
		}
	}
}

func TestCanonicalInput(t *testing.T) {
	type z struct {
		T time.Time `json:",omitempty"`
		U time.Time `json:",omitzero"`
	}
	for _, c := range []struct {
		v    any
		want string
	}{
		{map[string]any{"b": 1, "a": []int{2, 1}}, `{"a":[2,1],"b":1}`},
		{struct{ N int64 }{1<<62 + 1}, `{"N":4611686018427387905}`},
		{struct{ F float64 }{0.1}, `{"F":0.1}`},
		{z{}, `{"T":"0001-01-01T00:00:00Z"}`}, // omitempty keeps a struct's zero, omitzero does not
		{"\uFFFD", "\"\uFFFD\""},              // a real replacement character is a character
		{[]byte{0xff}, `"/w=="`},
		{json.RawMessage(`"\ud83d\uDE00 \u00e9"`), `"😀 é"`},             // both halves are one character
		{json.RawMessage(`"\\ud83d \\\\ud83d"`), `"\\ud83d \\\\ud83d"`}, // the text of an escape is no escape
		{`\ud83d`, `"\\ud83d"`},
	} {
		if b, err := canonical(c.v); err != nil || string(b) != c.want {
			t.Errorf("%v: %s %v, want %s", c.v, b, err, c.want)
		}
	}
	for _, bad := range []any{make(chan int), map[string]string{"k": "a\xff"}, []any{struct{ S string }{"\xc0"}}} {
		if _, err := canonical(bad); !errors.Is(err, ErrMisuse) {
			t.Errorf("%v: %v", bad, err)
		}
	}
	// Half of an emoji would be saved as U+FFFD, so that two texts would be one input.
	for _, half := range []string{`\ud83d`, `\uDE00`, `\ud83d\ud83d\ude00`, `\ud83d\u0041`, `\ud83d\n`, `\ud83d \ude00`, `\\\ud83d`} {
		for _, raw := range []string{`"` + half + `"`, `{"` + half + `":1}`} {
			if _, err := canonical(json.RawMessage(raw)); !errors.Is(err, ErrMisuse) {
				t.Errorf("%s: %v, want ErrMisuse", raw, err)
			}
		}
	}
}

func TestSchedule(t *testing.T) {
	type in struct{ Customer int }
	report := Define("report", func(Ctx, in) (int, error) { return 0, nil }, Version(2))
	spec := cron.Spec{Expr: cron.DailyAt("02:00").MustExpr()}
	d := Schedule(report, "nightly", spec, in{17}, Misfire(Skip, time.Hour), SkipIfRunning(), Jitter(time.Minute), Revision(3))
	if d.Err() != nil || d.Flow != "report" || string(d.Input) != `{"Customer":17}` || !strings.HasPrefix(d.Writer, "report v2 (") {
		t.Fatalf("%+v", d)
	}
	if d.Misfire != Skip || d.Window != time.Hour || !d.SkipIfRunning || d.Jitter != time.Minute || d.Revision != 3 || Schedule(report, "x", spec, in{}).Misfire != FireOnce {
		t.Fatalf("options: %+v", d)
	}
	tick := time.Date(2026, 10, 25, 2, 30, 0, 0, time.FixedZone("CEST", 7200))
	again := time.Date(2026, 10, 25, 2, 30, 0, 0, time.FixedZone("CET", 3600))
	if d.TickKey(tick) != "~schedule/nightly/2026-10-25T00:30:00Z" || d.TickKey(tick) == d.TickKey(again) || d.Slot() != "~schedule/report/nightly" {
		t.Fatal("the hour that comes twice is two ticks:", d.TickKey(tick), d.TickKey(again))
	}
	chans := Define("c", func(Ctx, chan int) (int, error) { return 0, nil })
	for name, bad := range map[string]ScheduleDef{"name": Schedule(report, "a/b", spec, in{}), "expression": Schedule(report, "x", cron.Spec{Expr: "nope"}, in{}), "input": Schedule(chans, "x", spec, make(chan int)), "flow": Schedule(Flow[in, int]{}, "x", spec, in{}), "pair of FireAll and SkipIfRunning": Schedule(report, "x", spec, in{}, SkipIfRunning(), Misfire(FireAll, 0))} {
		if !errors.Is(bad.Err(), ErrMisuse) {
			t.Errorf("a bad %s: %v", name, bad.Err())
		}
	}
}

// A schedule in a zone that not every worker would read alike is refused.
func TestScheduleRefusesAZoneThatIsNotTheSameEverywhere(t *testing.T) {
	report := Define("report", func(Ctx, int) (int, error) { return 0, nil })
	schedule := func(loc *time.Location) error {
		return Schedule(report, "nightly", cron.Spec{Expr: "0 2 * * *", Loc: loc}, 1).Err()
	}
	for what, loc := range map[string]*time.Location{"the machine's own": time.Local, "one without a name": time.FixedZone("", 5*3600+1800)} {
		if err := schedule(loc); !errors.Is(err, ErrMisuse) {
			t.Errorf("%s: %v, want ErrMisuse", what, err)
		}
	}
	for what, loc := range map[string]*time.Location{"none": nil, "UTC": time.UTC, "a fixed one": time.FixedZone("UTC+05:30", 5*3600+1800), "UTC without a name": time.FixedZone("", 0)} {
		if err := schedule(loc); err != nil {
			t.Errorf("%s: %v", what, err)
		}
	}
}

// A schedule that never fires is refused where it is written, and a rare one is not.
func TestScheduleRefusesADayThatNeverComes(t *testing.T) {
	report := Define("report", func(Ctx, int) (int, error) { return 0, nil })
	for expr, never := range map[string]bool{
		"0 0 30 2 *": true, "0 0 31 2,4,6,9,11 *": true, "0 0 30 2 */2": true, // "*/2" leaves no choice of days
		"0 0 29 2 *": false, "0 0 29 2 */6": false, "0 0 31 4,5 *": false, "0 0 30 2 1": false, "@every 90s": false,
	} {
		for what, loc := range map[string]*time.Location{"UTC": nil, "a fixed zone": time.FixedZone("UTC+14:00", 14*3600)} {
			err := Schedule(report, "nightly", cron.Spec{Expr: expr, Loc: loc}, 1).Err()
			if errors.Is(err, ErrMisuse) != never || never != (err != nil) {
				t.Errorf("%s in %s: %v, want a refusal: %v", expr, what, err, never)
			}
		}
	}
}

func TestLimits(t *testing.T) {
	fl := Define("sync", func(Ctx, string) (int, error) { return 0, nil })
	limited := fl.LimitBy(1, func(in string) string { return "acct:" + in }).LimitBy(20, func(string) string { return "all" }, ReleaseWhileWaiting(), SkipWhenFull())
	got, err := limited.LimitKeys([]byte(`"7"`))
	if err != nil || len(got) != 2 || got[0].Key != "acct:7" || got[0].Max != 1 || got[0].SkipWhenFull || got[1].Key != "all" || !got[1].ReleaseWhileWaiting || !got[1].SkipWhenFull {
		t.Fatalf("%+v %v", got, err)
	}
	// Two limits with one key are one: a run takes one slot of it, under both promises.
	acct := func(in string) string { return "acct:" + in }
	twice := fl.LimitBy(3, acct, ReleaseWhileWaiting()).LimitBy(9, func(string) string { return "all" }).LimitBy(2, acct, SkipWhenFull()).LimitBy(5, acct, ReleaseWhileWaiting())
	want := []journal.LimitKey{{Key: "acct:7", Max: 2, SkipWhenFull: true}, {Key: "all", Max: 9}}
	if got, err := twice.LimitKeys([]byte(`"7"`)); err != nil || !slices.Equal(got, want) {
		t.Fatalf("a key named three times: %+v %v, want %+v", got, err, want)
	}
	if own, _ := fl.LimitKeys([]byte(`"7"`)); own != nil || fl.Err() != nil {
		t.Fatal("LimitBy changed the flow it was called on")
	}
	if _, err := fl.LimitBy(1, func(string) string { return "~schedule/x" }).LimitKeys([]byte(`""`)); !errors.Is(err, ErrMisuse) {
		t.Fatal("a reserved key:", err)
	}
	for _, k := range []string{"", "a\x00b", "a\xffb"} {
		if _, err := fl.LimitBy(1, func(string) string { return k }).LimitKeys([]byte(`""`)); !errors.Is(err, ErrMisuse) {
			t.Fatalf("the limit key %q: %v", k, err)
		}
	}
	if fl.LimitBy(0, func(string) string { return "" }).Err() == nil || fl.LimitBy(1, nil).Err() == nil || (Flow[int, int]{}).LimitBy(1, nil).Err() == nil {
		t.Fatal("a limit that limits nothing was accepted")
	}
}

// TestTextsAreRefusedAlike: a label or a queue's name that some backend could not
// keep is refused before any backend sees it, and the longest one is not.
func TestTextsAreRefusedAlike(t *testing.T) {
	label := func(name, v string) StartOption { return Labels(map[string]string{"ok": "", name: v}) }
	s := strings.Repeat
	for what, c := range map[string]struct {
		opt  StartOption
		says string
	}{
		"longest label":        {label(s("n", 128), s("v", 1000)), ""},
		"longest queue":        {Queue(s("q", 128)), ""},
		"no text":              {Queue(""), ""},
		"no labels":            {Labels(nil), ""},
		"letters beyond ASCII": {label("ort", "Köln"), ""},
		"long name":            {label(s("n", 129), "v"), "is 129 bytes, the limit is 128"},
		"long value":           {label("url", s("ü", 501)), `the value of label "url"`},
		"long queue":           {Queue(s("q", 129)), "the limit is 128"},
		"zero byte":            {label("a", "x\x00"), "zero byte"},
		"zero byte in a queue": {Queue("x\x00"), "zero byte"},
		"not UTF-8":            {label("a", "x\xff"), "is not UTF-8"},
	} {
		var r StartRequest
		err := c.opt.startOpt(&r)
		if c.says == "" && err != nil || c.says != "" && (!errors.Is(err, ErrMisuse) || !strings.Contains(err.Error(), c.says)) {
			t.Errorf("%s: %v, want %q", what, err, c.says)
		}
	}
	if err := Define("f", func(Ctx, int) (int, error) { return 0, nil }, Queue(s("q", 129))).Err(); !errors.Is(err, ErrMisuse) {
		t.Error("a flow with a long queue:", err)
	}
}

func TestDefinition(t *testing.T) {
	sig := NewSignal[int]("s")
	fl := Define("f", func(Ctx, int) (int, error) { return 0, nil }, Version(3), UpgradeFrom(1), ContinueFrom(2), Accepts(sig, sig), Retry(RetryPolicy{Attempts: 2}), JobRetry(RetryPolicy{Attempts: 4}), Timeout(time.Hour), Queue("q"))
	var d Definition = fl
	if d.Err() != nil || d.Name() != "f" || d.Version() != 3 || d.UpgradeFrom() != 1 || d.ContinueFrom() != 2 || len(d.Accepts()) != 1 || d.RetryPolicy().Attempts != 2 || d.JobRetry().Attempts != 4 {
		t.Fatalf("%+v", d.definition())
	}
	if s := d.definition(); s.timeout != time.Hour || s.queue != "q" {
		t.Fatalf("%+v", s)
	}
	if fl.Key("k") != (RunRef{Flow: "f", Key: "k"}) || (RunRef{Flow: "f", Key: "k"}).String() != "f k" || (RunRef{ID: "r"}).String() != "r" || (RunRef{}).String() == "" {
		t.Fatal("refs")
	}
	if Define[int, int]("f", nil).Err() == nil || (Flow[int, int]{}).Err() == nil {
		t.Fatal("a flow with no function")
	}
}

const inst = "i_0123456789abcdef0123456789abcdef"

func TestIDRules(t *testing.T) {
	for _, ok := range []string{"a", "charge", "A-1._:@+=", strings.Repeat("x", 128)} {
		if err := validID("id", ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "a b", "a#0", "a/b", "a~b", "é", "a\n", strings.Repeat("x", 129)} {
		if err := validID("id", bad); !errors.Is(err, ErrMisuse) {
			t.Errorf("%q was accepted: %v", bad, err)
		}
	}
	id := string(journal.NewRunID())
	for k, ok := range map[string]bool{"order-42/2": true, strings.Repeat("k", 255): true, "": false, strings.Repeat("k", 256): false, "a#1": false, "~schedule/x": false, "a b": false, id: false, "r_short": true} {
		if err := validRunKey("run key", k); (err == nil) != ok {
			t.Errorf("run key %q: %v", k, err)
		}
	}
	if validRunID(RunID(id)) != nil || validRunID("r~g1") == nil {
		t.Error("a run id is a run key or the library's own form")
	}
}

// madeKeys are every key the library makes for one id and one of everything
// else. No two of them, and none of two different ids, may be equal.
func madeKeys(id, flow, hash string, n, attempt int) []string {
	req := requestKey(inst, id, hash, n)
	call := journal.CallChild(req, flow)
	item := spawnItemKey(inst, id, hash, n)
	out := []string{runCallKey(inst, id, attempt)}
	for d := range 3 {
		out = append(out, journal.WithDecline(req, d), journal.WithDecline(call, d), journal.WithDecline(item, d))
	}
	for _, from := range []string{req, runCallKey(inst, id, attempt), journal.BodyKey(inst)} {
		out = append(out, derivedKey(from, "start", flow, hash, n), derivedKey(from, "send", flow, hash, n))
	}
	return out
}

func FuzzKeysNeverCollide(f *testing.F) {
	f.Add("a", "b", "f", "g", 0, 1)
	f.Add("a", "a:1", "call", "call", 1, 0)
	f.Add("spawn", "start", "send", "start", 11, 1)
	f.Fuzz(func(t *testing.T, id1, id2, flow1, flow2 string, n1, n2 int) {
		if validID("id", id1) != nil || validID("id", id2) != nil || validID("flow", flow1) != nil || validID("flow", flow2) != nil || n1 < 0 || n2 < 0 || n1 > 99999 || n2 > 99999 {
			t.Skip()
		}
		compareKeys(t, id1, flow1, n1, id2, flow2, n2)
	})
}

func compareKeys(t *testing.T, id1, flow1 string, n1 int, id2, flow2 string, n2 int) {
	t.Helper()
	const h = "0123456789abcdef"
	seen := map[string]int{}
	for i, k := range madeKeys(id1, flow1, h, n1, n1+1) {
		if len(k) > 512 {
			t.Fatalf("key of %d bytes: %s", len(k), k)
		}
		if validRunKey("k", k) == nil && !strings.Contains(k, "~a") {
			t.Fatalf("an author could give the key %s", k)
		}
		if j, dup := seen[k]; dup && !(flow1 == "" && i == j) {
			t.Fatalf("one call makes %s twice", k)
		}
		seen[k] = i
	}
	if id1 == id2 && flow1 == flow2 && n1 == n2 {
		return
	}
	for i, k := range madeKeys(id2, flow2, h, n2, n2+1) {
		j, same := seen[k]
		if !same {
			continue
		}
		// Keys that do not hold the flow, or not the id, are rightly equal
		// when what they do hold is.
		noFlow := i == 0 || i%3 != 2 && i <= 9
		if i == j && (id1 == id2 && n1 == n2 && noFlow || flow1 == flow2 && n1 == n2 && i >= 14) {
			continue
		}
		t.Fatalf("(%q,%q,%d) and (%q,%q,%d) both make %s", id1, flow1, n1, id2, flow2, n2, k)
	}
}

func TestKeysNeverCollideAtRandom(t *testing.T) {
	const letters = "ab01._-:@+="
	word := func() string {
		b := make([]byte, 1+rand.IntN(4))
		for i := range b {
			b[i] = letters[rand.IntN(len(letters))]
		}
		return string(b)
	}
	for range 50_000 {
		compareKeys(t, word(), word(), rand.IntN(12), word(), word(), rand.IntN(12))
	}
}

func TestKeyForms(t *testing.T) {
	const h = "0123456789abcdef"
	req := requestKey(inst, "ship", h, 2)
	tick := time.Date(2026, 3, 29, 3, 0, 0, 0, time.FixedZone("CEST", 7200))
	for got, want := range map[string]string{
		positionKey("page", 3):             "page#3",
		req:                                inst + "/ship~h" + h + "#2",
		journal.WithDecline(req, 1):        inst + "/ship~h" + h + "#2~d1",
		runCallKey(inst, "sms", 1):         inst + "/sms~a1",
		journal.CallChild(req, "shipping"): inst + "/ship~h" + h + "#2~call/shipping",
		journal.WithDecline(journal.CallChild(req, "sh"), 3):     inst + "/ship~h" + h + "#2~d3~call/sh",
		journal.WithDecline(spawnItemKey(inst, "kids", h, 0), 1): inst + "/kids/spawn/" + h + "#0~d1",
		derivedKey(req, "start", "mail", h, 0):                   req + "/start/mail/" + h + "#0",
		derivedKey(req, "send", "paid", h, 1):                    req + "/send/paid/" + h + "#1",
		bodyKey(inst, map[string]int{inst + "/~body": 2}):        inst + "/~body~d2",
		scheduleKey("nightly", tick):                             "~schedule/nightly/2026-03-29T01:00:00Z",
		scheduleSlot("report", "nightly"):                        "~schedule/report/nightly",
	} {
		if got != want {
			t.Errorf("%s, want %s", got, want)
		}
	}
	long := strings.Repeat("x", 128)
	if n := len(journal.WithDecline(requestKey(inst, long, h, 99999), 999)); n > 192 {
		t.Errorf("a CallKey of %d bytes", n)
	}
}

func TestGenerationInstance(t *testing.T) {
	a := generationInstance(inst, 2, "h1")
	if a != generationInstance(inst, 2, "h1") || len(a) != len(inst) || !strings.HasPrefix(a, "i_") {
		t.Fatalf("not one id for one generation and input: %s", a)
	}
	for _, other := range []string{generationInstance(inst, 3, "h1"), generationInstance(inst, 2, "h2"), generationInstance("i_x", 2, "h1"), inst} {
		if other == a {
			t.Fatal("two generations share an instance id")
		}
	}
	if !isRunIDForm(string(inlineChildID("f", "some key"))) || inlineChildID("f", "a") == inlineChildID("f", "b") || inlineChildID("f", "a") == inlineChildID("g", "a") {
		t.Fatal("an inline child's id")
	}
}

func TestAddresses(t *testing.T) {
	a := journal.Address{Instance: inst, Attempt: 12, Key: "kids#3"}
	if got, ok := journal.ParseAddress(a.String()); !ok || got != a {
		t.Fatalf("%v %v", got, ok)
	}
	for _, s := range []string{a.EndSignal(), a.GroupSignal(), a.EndedSignal()} {
		if got, ok := journal.AddressOf(s); !ok || got != a {
			t.Errorf("%s: %v %v", s, got, ok)
		}
		if validID("signal name", s) == nil {
			t.Errorf("an author could name a signal %s", s)
		}
	}
	for _, bad := range []string{"", "x", "i@a/k", "i@a0/k", "i@a01/k", "i@a1/", "@a1/k", "approval"} {
		if _, ok := journal.ParseAddress(bad); ok {
			t.Errorf("%q parsed", bad)
		}
	}
	if journal.SignalName(journal.SignalKey(a.GroupSignal(), 0)) != a.GroupSignal() {
		t.Error("a signal's name does not come back from its key")
	}
}

// The end of a child that an older release saved does not say what the child left.
// A parent does not believe its mark, and no retry starts the child again.
func TestAChildEndThatDoesNotSayWhatIsLeft(t *testing.T) {
	for name, c := range map[string]struct {
		end  journal.ChildEnd
		want bool
	}{
		"says nothing of it": {journal.ChildEnd{}, false},
		"left nothing":       {journal.ChildEnd{NothingLeft: true}, true},
		"had no effect":      {journal.ChildEnd{NoEffect: true}, true},
		"is a definite no":   {journal.ChildEnd{Definite: true}, true},
	} {
		c.end.Status, c.end.Err, c.end.Code = journal.RunFailed, "no such address", "permanent"
		err := callError(nil, journal.Record{Key: "ship#0", Err: &journal.SavedError{Msg: c.end.Err, Code: c.end.Code, End: &c.end}})
		if IsPermanent(err) != c.want {
			t.Errorf("an end that %s: permanent %v, want %v", name, !c.want, c.want)
		}
		if _, again := (RetryPolicy{Attempts: 3}).nextTry(1, startOfTest, startOfTest, err); again {
			t.Errorf("an end that %s: a retry follows", name)
		}
	}
}

var startOfTest = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// ownWord is an error of the app that says itself whether it is permanent.
type ownWord struct {
	isNo bool
	err  error
}

func (e ownWord) Error() string   { return e.err.Error() }
func (e ownWord) Permanent() bool { return e.isNo }
func (e ownWord) Unwrap() error   { return e.err }

// Of several errors in one, a no does not speak for the others: work that stands beside
// it, or may, makes the whole not permanent, live and read from the save, and so does an
// error of the app that says it is not permanent. Only after that one a policy may try again.
func TestANoDoesNotSpeakForTheErrorsBesideIt(t *testing.T) {
	refused := Permanent(errors.New("declined"))
	call := func(code string) error { return &CallError{Msg: "x", code: code, call: "x#0"} }
	run := func(code string) error { return &RunError{Err: endError(nil, StatusFailed, "x", code, nil, "")} }
	partial, no, lost := call("partial"), call("permanent"), call("")
	isNot := ownWord{false, errors.New("no reply")}
	for name, c := range map[string]struct {
		err       error
		permanent bool
		definite  bool // it is the action's own no
		retried   bool // a policy may try again
	}{
		"a no":                                 {refused, true, true, false},
		"two noes":                             {errors.Join(refused, no), true, true, false},
		"a no, then what stands":               {errors.Join(refused, partial), false, false, false},
		"what stands, then a no":               {errors.Join(partial, refused), false, false, false},
		"two wrapped":                          {fmt.Errorf("%w, then %w", partial, no), false, false, false},
		"a run that left something":            {errors.Join(run("partial"), refused), false, false, false},
		"a call whose reply is lost":           {errors.Join(lost, no), false, false, false},
		"a run nobody knows the work of":       {errors.Join(refused, run("")), false, false, false},
		"deep inside":                          {fmt.Errorf("a: %w", errors.Join(refused, fmt.Errorf("b: %w", lost))), false, false, false},
		"a result that was not saved":          {errors.Join(no, call("unsaved")), false, false, false},
		"an error of the app's own":            {errors.Join(errors.New("a"), refused), true, true, false},
		"marked, round what stands":            {Permanent(partial), false, false, false},
		"marked, round a run that left it":     {Permanent(fmt.Errorf("a: %w", run("partial"))), false, false, false},
		"marked, round what was not saved":     {Permanent(call("unsaved")), false, false, false},
		"marked by one who knows of the reply": {Permanent(lost), true, true, false},
		"marked, round a join":                 {Permanent(errors.Join(lost, no)), true, true, false},
		"not a no by its type":                 {isNot, false, false, true},
		"that, then a no":                      {errors.Join(isNot, refused), false, false, true},
		"a no, then that":                      {errors.Join(refused, isNot), false, false, true},
		"that round a no":                      {ownWord{false, refused}, false, false, true},
		"a no by its type":                     {ownWord{true, errors.New("a")}, true, true, false},
		"that beside a plain one":              {errors.Join(errors.New("a"), ownWord{true, errors.New("b")}), true, true, false},
		"that round one that is not a no":      {ownWord{true, isNot}, true, true, false},
		"marked, round one that is not a no":   {Permanent(isNot), true, true, false},
		"nothing was sent, by an own word":     {unsentError{isNot}, false, true, true},
	} {
		saved := saveError(nil, c.err)
		again := endError(nil, StatusFailed, saved.Msg, saved.Code, saved.Type, saved.Call)
		if live, read := IsPermanent(c.err), IsPermanent(again); live != c.permanent || read != c.permanent {
			t.Errorf("%s: permanent %v, read from the save %v; want %v", name, live, read, c.permanent)
		}
		if got := isDefinite(c.err); got != c.definite {
			t.Errorf("%s: definite %v, want %v", name, got, c.definite)
		}
		if _, retry := (RetryPolicy{Attempts: 3}).nextTry(1, startOfTest, startOfTest, c.err); retry != c.retried {
			t.Errorf("%s: a retry follows: %v, want %v", name, retry, c.retried)
		}
	}
}

// lateAnswer is a journal that lets meanwhile happen between a snapshot and its answer.
type lateAnswer struct {
	journal.Journal
	kept      []journal.Record
	meanwhile func()
}

func (j *lateAnswer) Snapshot(context.Context, journal.RunID) (journal.Snapshot, error) {
	s := journal.Snapshot{Records: slices.Clone(j.kept)}
	if f := j.meanwhile; f != nil {
		j.meanwhile = nil
		f()
	}
	return s, nil
}

// Two Go branches read the signals again at once. The one whose answer comes last read
// before the signal came: it does not take away what the other one added, or a wait that
// is due there would end as timed out. A signal withdrawn since is forgotten.
func TestAnOldReadForgetsNoSignalThatCameSince(t *testing.T) {
	sig := func(key string, seq int64) journal.Record {
		return journal.Record{Kind: journal.KindSignal, Key: key, Seq: seq}
	}
	withdrawn, stays, came := sig("withdrawn", 1), sig("stays", 2), sig("came", 3)
	j := &lateAnswer{kept: []journal.Record{withdrawn, stays}}
	p := &pass{req: journal.PassRequest{Journal: j}, store: context.Background()}
	refresh := func() {
		if err := p.refreshSignals(); err != nil {
			t.Error(err)
		}
	}
	refresh()
	j.kept = []journal.Record{stays}
	j.meanwhile = func() {
		j.kept = append(j.kept, came)
		refresh()
	}
	refresh()
	var got []string
	for _, s := range p.history.signals {
		got = append(got, s.rec.Key)
	}
	if want := []string{"stays", "came"}; !slices.Equal(got, want) {
		t.Errorf("the pass knows the signals %v, want %v", got, want)
	}
}

// The place of a call keeps five digits for its count, so no host may allow more records.
func TestAHistoryHasAnUpperBound(t *testing.T) {
	for given, want := range map[int]int{0: journal.DefaultMaxRecords, 5: 5, 99_999: 99_999, 100_000: 99_999} {
		if got := newHistory(journal.Limits{Records: given}).limits.Records; got != want {
			t.Errorf("a limit of %d records counts as %d, want %d", given, got, want)
		}
	}
}

// putless is a journal that counts what reaches it.
type putless struct {
	journal.Journal
	puts int
}

func (j *putless) Put(context.Context, journal.RunID, journal.Lease, ...journal.Record) error {
	j.puts++
	return nil
}

// A branch is blocked on a body that parked. Once the pass gave it up, another worker may
// have the run: a branch that wakes then begins no call and saves nothing, and the pass ends
// as it was, with no fault of its own.
func TestABranchThatWasGivenUpBeginsNothing(t *testing.T) {
	j := &putless{}
	p := newPass(t.Context(), journal.PassRequest{Journal: j, Grace: time.Millisecond}, flowSettings{name: "f"})
	release, err := p.enterCall()
	if err != nil {
		t.Fatalf("the setting: a pass that goes on refuses a call: %v", err)
	}
	release()
	if err := p.put(journal.Record{Key: "before#0"}); err != nil || j.puts != 1 {
		t.Fatalf("the setting: a pass that goes on saves a record: %v, %d puts", err, j.puts)
	}
	p.history.load([]journal.Record{{Key: "left#0", Kind: journal.KindDo, Status: journal.StatusDone}})
	p.crew.active, p.crew.waiters = 2, 1 // the blocked branch and the next one; another waiter, which looks for a stall
	asks, went := make(chan struct{}), make(chan bool, 1)
	go func() { // a branch with a new call, which waits until the saved one is reached
		p.mu.Lock()
		defer p.mu.Unlock()
		close(asks)
		went <- p.crew.awaitRecords("new#0")
	}()
	<-asks
	p.crew.waitParked(make(chan struct{})) // the blocked branch never ends
	if !p.crew.abandoned {
		t.Fatal("the setting: the branch was not given up")
	}
	if p.crew.leftAfter != time.Millisecond {
		t.Errorf("the host hears that code was left at work after %v, want the grace", p.crew.leftAfter)
	}
	if _, err := p.enterCall(); !errors.Is(err, journal.ErrLeaseLost) {
		t.Errorf("a call of the branch: %v, want ErrLeaseLost", err)
	}
	if err := p.put(journal.Record{Key: "after#0"}); !errors.Is(err, journal.ErrLeaseLost) || j.puts != 1 {
		t.Errorf("a record of the branch: %v, and %d puts; want ErrLeaseLost and the 1 before", err, j.puts)
	}
	select {
	case mayCall := <-went:
		if mayCall {
			t.Error("the call that waited may run")
		}
	case <-time.After(10 * time.Second):
		t.Error("the branch that waited for the saved call waits for ever")
	}
	if f := p.fault.Load(); f != nil {
		t.Errorf("the pass ends with the fault %v of a branch that it gave up", *f)
	}
}

// A call that gives something back is at work, or waits for its next try, when new code sends
// it without its key. It may have worked, and the provider could not tell the next one from it.
func TestARefundInFlightKeepsItsKey(t *testing.T) {
	sent := journal.Record{Key: "refund#0", Kind: journal.KindDo, Status: journal.StatusRunning, Compensates: "pay#0", Keyed: true, Canon: []byte(`1`)}
	with := func(change func(*journal.Record)) journal.Record {
		r := sent
		change(&r)
		return r
	}
	plain := with(func(r *journal.Record) { r.Compensates = "" })
	for name, c := range map[string]struct {
		r       journal.Record
		below   bool // the run gives something back for a run above
		now     call
		changed bool
	}{
		"it sends its key still":         {r: sent, now: call{keyed: true}},
		"it sends no key now":            {r: sent, changed: true},
		"it waits for its try":           {r: with(func(r *journal.Record) { r.Status = journal.StatusRetry }), changed: true},
		"it snoozed":                     {r: with(func(r *journal.Record) { r.Status = journal.StatusSnooze }), changed: true},
		"nothing was sent yet":           {r: with(func(r *journal.Record) { r.Status, r.Definite = journal.StatusRetry, true })},
		"its input was not saved":        {r: with(func(r *journal.Record) { r.Status, r.Canon = journal.StatusRetry, nil })},
		"nothing was sent, it looks now": {r: with(func(r *journal.Record) { r.Status, r.Definite = journal.StatusRetry, true }), now: call{looks: true}},
		"it is over":                     {r: with(func(r *journal.Record) { r.Status = journal.StatusDone })},
		"it never sent a key":            {r: with(func(r *journal.Record) { r.Keyed = false })},
		"it only looked":                 {r: with(func(r *journal.Record) { r.ReadOnly = true })},
		"it gives nothing back":          {r: plain},
		"in a run that gives back":       {r: plain, below: true, changed: true},
		"with its key, there":            {r: plain, below: true, now: call{keyed: true}},
		"it only looks now, there":       {r: plain, below: true, now: call{looks: true}, changed: true},
	} {
		t.Run(name, func(t *testing.T) {
			p := &pass{run: journal.Begun{GivesBack: c.below}}
			c.now.canon = []byte(`1`)
			if err := p.sameLink(c.r, c.now, c.r.Compensates); errors.Is(err, ErrChanged) != c.changed {
				t.Errorf("%v, want ErrChanged: %v", err, c.changed)
			}
		})
	}
}

// A pass stands still only when no call runs and no host code works, and then for the whole
// grace: a codec that asks a slow key service is at work.
func TestAPassStandsStill(t *testing.T) {
	p := newPass(t.Context(), journal.PassRequest{Grace: time.Nanosecond}, flowSettings{name: "f"})
	c := &p.crew
	long := c.begun.Add(-time.Hour)
	c.begun = long // it last moved an hour ago
	if !c.isIdle(long) {
		t.Fatal("the setting: a pass where nothing happened for an hour goes on")
	}
	if err := p.host("the codec", func() error {
		if c.isIdle(long) {
			t.Error("a pass whose codec is at work stands still")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	p.grace = time.Hour
	if c.isIdle(long) {
		t.Error("a pass whose codec has just answered stands still")
	}
	if err := p.host("the codec", func() error { panic("a bug") }); err == nil || c.hostWork.Load() != 0 {
		t.Errorf("%v, and %d pieces of host code count as at work after the panic, want 0", err, c.hostWork.Load())
	}
}

// A pass that parks knows when each of its calls between two tries is due. One that nobody
// parked on would be forgotten: the run is given back, with an error that says whose fault it is.
func TestAParkForgetsNoCallBetweenTries(t *testing.T) {
	for _, status := range []journal.Status{journal.StatusRetry, journal.StatusSnooze} {
		for _, parkedOn := range []bool{true, false} {
			p := newPass(t.Context(), journal.PassRequest{}, flowSettings{name: "f"})
			p.history.load([]journal.Record{{Key: "pay#0", Kind: journal.KindDo, Status: status}})
			p.history.reach("pay#0")
			waits := []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}
			want := journal.PassLost
			if parkedOn {
				waits, want = append(waits, journal.Waiting{Kind: journal.KindDo, Key: "pay#0"}), journal.PassWaiting
			}
			p.ending.park(waits)
			if out := p.ending.decide(bodyEnd{}); out.End != want {
				t.Errorf("a call in %s, parked on %v: the pass ends %s, %v; want %s", status, parkedOn, out.End, out.Err, want)
			}
		}
	}
}
