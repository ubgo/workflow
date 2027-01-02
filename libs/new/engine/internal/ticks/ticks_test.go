package ticks

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
)

var nine = time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC)

func hourlyFrom(next time.Time, p workflow.MisfirePolicy, window time.Duration) backend.ScheduleRow {
	return backend.ScheduleRow{Next: next, Def: workflow.ScheduleDef{Spec: cron.Spec{Expr: "0 * * * *"}, Misfire: p, Window: window}}
}

func hours(ts []time.Time) (hs []int) {
	for _, t := range ts {
		hs = append(hs, t.Hour())
	}
	return hs
}

// Each misfire policy over the ticks 10:00 to 14:00, found at 14:30 and, on
// time, at 14:00:30.
func TestDue(t *testing.T) {
	for name, c := range map[string]struct {
		policy workflow.MisfirePolicy
		window time.Duration
		at     time.Duration
		want   []int
	}{
		"once":                   {workflow.FireOnce, 0, 330 * time.Minute, []int{14}},
		"skip":                   {workflow.Skip, 0, 330 * time.Minute, nil},
		"all":                    {workflow.FireAll, 0, 330 * time.Minute, []int{10, 11, 12, 13, 14}},
		"all, in a window":       {workflow.FireAll, 2 * time.Hour, 330 * time.Minute, []int{13, 14}},
		"skip, one on time":      {workflow.Skip, 0, 5*time.Hour + 30*time.Second, []int{14}},
		"once, one on time":      {workflow.FireOnce, 0, 5*time.Hour + 30*time.Second, []int{14}},
		"nothing is due":         {workflow.FireAll, 0, 59 * time.Minute, nil},
		"the tick's own instant": {workflow.Skip, 0, time.Hour, []int{10}},
	} {
		now := nine.Add(c.at)
		got, next, err := Due(hourlyFrom(nine.Add(time.Hour), c.policy, c.window), now, time.Minute, 32)
		if err != nil {
			t.Fatal(err)
		}
		if h := hours(got); len(h) != len(c.want) {
			t.Errorf("%s: %v, want %v", name, h, c.want)
		} else {
			for i := range h {
				if h[i] != c.want[i] {
					t.Errorf("%s: %v, want %v", name, h, c.want)
				}
			}
		}
		if want := now.Truncate(time.Hour).Add(time.Hour); !next.Equal(want) {
			t.Errorf("%s: next is %v, want %v", name, next, want)
		}
	}
}

// One call answers up to the limit, and the next fire time is the first tick
// it left.
func TestDueStopsAtTheLimit(t *testing.T) {
	got, next, err := Due(hourlyFrom(nine.Add(time.Hour), workflow.FireAll, 0), nine.Add(330*time.Minute), time.Minute, 2)
	if err != nil || len(got) != 2 || !next.Equal(nine.Add(3*time.Hour)) {
		t.Errorf("%v, next %v, %v; want 10:00 and 11:00, then 12:00", got, next, err)
	}
}

// FireOnce makes one run of all ticks found, on time or missed, also of more than
// one call answers under another policy.
func TestFireOnceFoldsAllTicks(t *testing.T) {
	for name, late := range map[string]time.Duration{"a few, on time": 25 * time.Second, "many, on time": time.Minute, "many, most of them missed": time.Hour} {
		row := hourlyFrom(nine, workflow.FireOnce, 0)
		row.Def.Spec.Expr = "@every 1s"
		got, next, err := Due(row, nine.Add(late), time.Minute, 32)
		if err != nil || len(got) != 1 || !got[0].Equal(nine.Add(late)) || !next.Equal(nine.Add(late+time.Second)) {
			t.Errorf("%s: %v, next %v, %v; want the newest alone", name, got, next, err)
		}
	}
}

func TestRow(t *testing.T) {
	east := time.FixedZone("east", 5*3600+1800)
	d := workflow.ScheduleDef{Flow: "f", Name: "s", Spec: cron.Spec{Expr: "0 9 * * *", Loc: east}}
	r, err := Row(d, nine)
	if err != nil || !r.Next.Equal(time.Date(2027, 3, 2, 9, 0, 0, 0, east)) {
		t.Fatalf("next %v, %v; want nine o'clock in its own zone", r.Next, err)
	}
	same, _ := Row(d, nine.Add(time.Hour))
	d.Spec.Loc = time.UTC
	if other, _ := Row(d, nine); same.Hash != r.Hash || other.Hash == r.Hash {
		t.Error("the hash is of the declaration: the same later, another in another zone")
	}
	d.Spec.Loc = time.FixedZone("east", 5*3600)
	if other, _ := Row(d, nine); other.Hash == r.Hash {
		t.Error("two offsets under one name have one hash")
	}
	d.Spec.Expr = "nine"
	if _, err := Row(d, nine); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a bad expression: %v, want ErrMisuse", err)
	}
}

// TestTheHashIsOfWhatTheAuthorDeclares goes through every field of a declaration, so that a
// new one has to be put on one side or the other.
func TestTheHashIsOfWhatTheAuthorDeclares(t *testing.T) {
	d := workflow.ScheduleDef{Flow: "f", Name: "s", Spec: cron.Spec{Expr: "0 9 * * *"}, Input: []byte(`{}`), Writer: "f v1 (main.In)"}
	was := declHash(d)
	changed := map[string]func(*workflow.ScheduleDef){
		"Flow":          func(d *workflow.ScheduleDef) { d.Flow = "g" },
		"Name":          func(d *workflow.ScheduleDef) { d.Name = "z" },
		"Spec":          func(d *workflow.ScheduleDef) { d.Spec.Expr = "0 8 * * *" },
		"Input":         func(d *workflow.ScheduleDef) { d.Input = []byte(`{"n":1}`) },
		"Misfire":       func(d *workflow.ScheduleDef) { d.Misfire = workflow.FireAll },
		"Window":        func(d *workflow.ScheduleDef) { d.Window = time.Hour },
		"SkipIfRunning": func(d *workflow.ScheduleDef) { d.SkipIfRunning = true },
		"Jitter":        func(d *workflow.ScheduleDef) { d.Jitter = time.Minute },
		"Revision":      func(d *workflow.ScheduleDef) { d.Revision = 1 },
	}
	byRelease := map[string]func(*workflow.ScheduleDef){ // it changes with a release, and the schedule does not
		"Writer": func(d *workflow.ScheduleDef) { d.Writer = "f v2 (main.In)" },
	}
	for _, f := range reflect.VisibleFields(reflect.TypeFor[workflow.ScheduleDef]()) {
		if !f.IsExported() {
			continue
		}
		change, isDeclared := changed[f.Name]
		if !isDeclared {
			change = byRelease[f.Name]
		}
		if change == nil {
			t.Errorf("%s: does the author declare it, or does a release change it?", f.Name)
			continue
		}
		now := d
		change(&now)
		if isOther := declHash(now) != was; isOther != isDeclared {
			t.Errorf("another %s gives another hash: %v, want %v", f.Name, isOther, isDeclared)
		}
	}
}

func TestJitter(t *testing.T) {
	if Jitter("k", 0) != 0 {
		t.Error("no spread, a delay")
	}
	a, b := Jitter("k", time.Hour), Jitter("k", time.Hour)
	if a != b || a < 0 || a >= time.Hour || a == Jitter("another", time.Hour) {
		t.Errorf("%v and %v: one delay for each key, below the spread", a, b)
	}
}
