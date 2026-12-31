package workflow

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/cron"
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
}

func TestSchedule(t *testing.T) {
	type in struct{ Customer int }
	report := Define("report", func(Ctx, in) (int, error) { return 0, nil }, Version(2))
	spec := cron.Spec{Expr: cron.DailyAt("02:00").MustExpr()}
	d := Schedule(report, "nightly", spec, in{17}, Misfire(FireAll, time.Hour), SkipIfRunning(), Jitter(time.Minute), Revision(3))
	if d.Err() != nil || d.Flow != "report" || string(d.Input) != `{"Customer":17}` || !strings.HasPrefix(d.Writer, "report v2 (") {
		t.Fatalf("%+v", d)
	}
	if d.Misfire != FireAll || d.Window != time.Hour || !d.SkipIfRunning || d.Jitter != time.Minute || d.Revision != 3 || Schedule(report, "x", spec, in{}).Misfire != FireOnce {
		t.Fatalf("options: %+v", d)
	}
	tick := time.Date(2026, 10, 25, 2, 30, 0, 0, time.FixedZone("CEST", 7200))
	again := time.Date(2026, 10, 25, 2, 30, 0, 0, time.FixedZone("CET", 3600))
	if d.TickKey(tick) != "~schedule/nightly/2026-10-25T00:30:00Z" || d.TickKey(tick) == d.TickKey(again) || d.Slot() != "~schedule/report/nightly" {
		t.Fatal("the hour that comes twice is two ticks:", d.TickKey(tick), d.TickKey(again))
	}
	chans := Define("c", func(Ctx, chan int) (int, error) { return 0, nil })
	for name, bad := range map[string]ScheduleDef{"name": Schedule(report, "a/b", spec, in{}), "expression": Schedule(report, "x", cron.Spec{Expr: "nope"}, in{}), "input": Schedule(chans, "x", spec, make(chan int)), "flow": Schedule(Flow[in, int]{}, "x", spec, in{})} {
		if !errors.Is(bad.Err(), ErrMisuse) {
			t.Errorf("a bad %s: %v", name, bad.Err())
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
	if own, _ := fl.LimitKeys([]byte(`"7"`)); own != nil || fl.Err() != nil {
		t.Fatal("LimitBy changed the flow it was called on")
	}
	if _, err := fl.LimitBy(1, func(string) string { return "~schedule/x" }).LimitKeys([]byte(`""`)); !errors.Is(err, ErrMisuse) {
		t.Fatal("a reserved key:", err)
	}
	if fl.LimitBy(0, func(string) string { return "" }).Err() == nil || fl.LimitBy(1, nil).Err() == nil || (Flow[int, int]{}).LimitBy(1, nil).Err() == nil {
		t.Fatal("a limit that limits nothing was accepted")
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
